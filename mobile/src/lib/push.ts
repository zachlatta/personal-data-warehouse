import Constants from 'expo-constants';
import * as Device from 'expo-device';
import * as Notifications from 'expo-notifications';
import { Platform } from 'react-native';
import * as SecureStore from 'expo-secure-store';
import { openDeepLink } from './deep-link';
import { OpenQueue, notificationOpenLink, prepareNotificationOpen } from './notification-open-queue';
import { rememberMutationRequest, seedMutationRequestFromNotification } from './mutation-cache';

import { approveMutationRequest, fetchPushCategories, registerPushDevice, rejectMutationRequest, undoMutationRequest } from './api';
import type { AppConfig } from './config';
import { disabledAndroidChannels, pushCapabilities } from './push-capabilities';

// Foreground notifications still show a banner; the default would swallow them.
Notifications.setNotificationHandler({
  handleNotification: async () => ({
    shouldShowBanner: true,
    shouldShowList: true,
    shouldPlaySound: true,
    shouldSetBadge: false,
  }),
});

export type PushStatus =
  | { state: 'unsupported'; reason: string }
  | { state: 'denied' }
  | { state: 'registered'; token: string }
  | { state: 'error'; message: string };

function projectId(): string | undefined {
  const fromEas = Constants.expoConfig?.extra?.eas?.projectId as string | undefined;
  return fromEas ?? (Constants.easConfig?.projectId as string | undefined);
}

// The channel every alert is sent to (AndroidChannelID in app/internal/push).
// Android shows a banner only for a high-importance channel; without one an
// alert lands silently in Expo's default-importance fallback.
export const ANDROID_CHANNEL_ID = 'default';

// Every alert is drawn by the native PdwMessagingService
// (plugins/with-messaging-notifications.js), which also creates every channel
// lazily for an alert before first launch. Creating them here on launch lets
// users tune each source in Android notification settings immediately.
export const ANDROID_MESSAGES_CHANNEL_ID = 'messages';
export const ANDROID_SLACK_CHANNEL_ID = 'slack';
export const ANDROID_WHATSAPP_CHANNEL_ID = 'whatsapp';
export const ANDROID_MAIL_CHANNEL_ID = 'mail';
export const ANDROID_CALENDAR_CHANNEL_ID = 'calendar';
export const ANDROID_MUTATIONS_CHANNEL_ID = 'mutations';

async function ensureAndroidChannel(): Promise<void> {
  if (Platform.OS !== 'android') return;
  const specs = [
    { id: ANDROID_CHANNEL_ID, name: 'Alerts', description: 'General PDW alerts' },
    { id: ANDROID_MESSAGES_CHANNEL_ID, name: 'Messages', description: 'SMS, MMS, RCS and iMessage conversations' },
    { id: ANDROID_SLACK_CHANNEL_ID, name: 'Slack', description: 'Slack DMs, channels and threads' },
    { id: ANDROID_WHATSAPP_CHANNEL_ID, name: 'WhatsApp', description: 'WhatsApp chats and groups' },
    { id: ANDROID_MAIL_CHANNEL_ID, name: 'Mail', description: 'Gmail messages' },
    { id: ANDROID_CALENDAR_CHANNEL_ID, name: 'Calendar', description: 'Calendar invites and reminders' },
    { id: ANDROID_MUTATIONS_CHANNEL_ID, name: 'Approvals', description: 'PDW mutation approvals and policy outcomes' },
  ];
  for (const spec of specs) {
    await Notifications.setNotificationChannelAsync(spec.id, {
      name: spec.name,
      description: spec.description,
      importance: Notifications.AndroidImportance.HIGH,
      showBadge: true,
    });
  }
}

// Ask for permission, get the Expo push token, and tell the warehouse about
// it. A simulator or emulator cannot receive remote pushes, so this reports
// `unsupported` there rather than failing; the rest of the app does not
// depend on it. On Android the channel is created first: Android 13 shows the
// permission prompt only once the app has a channel.
export async function registerForPush(config: AppConfig, askPermission = true): Promise<PushStatus> {
  try {
    await ensureAndroidChannel();
  } catch (error) {
    console.warn('notification channel not created', error);
  }
  if (!Device.isDevice) {
    return { state: 'unsupported', reason: 'Push notifications need a physical device (simulators and emulators cannot receive them).' };
  }
  try {
    let { status } = await Notifications.getPermissionsAsync();
    if (status !== 'granted' && askPermission) {
      status = (await Notifications.requestPermissionsAsync()).status;
    }
    if (status !== 'granted') return { state: 'denied' };
    const id = projectId();
    if (!id) return { state: 'error', message: 'No EAS projectId in app config.' };
    const token = (await Notifications.getExpoPushTokenAsync({ projectId: id })).data;
    let disabledChannels: string[] | undefined;
    if (Platform.OS === 'android') {
      try {
        disabledChannels = disabledAndroidChannels(await Notifications.getNotificationChannelsAsync());
      } catch (error) {
        console.warn('notification channels not read', error);
      }
    }
    await registerPushDevice(config, {
      expo_push_token: token,
      device_name: Device.deviceName ?? `${Device.manufacturer ?? ''} ${Device.modelName ?? ''}`.trim(),
      platform: Platform.OS,
      app_version: Constants.expoConfig?.version ?? '',
      capabilities: pushCapabilities(Constants.expoConfig?.extra, Platform.OS),
      ...(disabledChannels !== undefined ? { disabled_channels: disabledChannels } : {}),
    });
    return { state: 'registered', token };
  } catch (error) {
    return { state: 'error', message: error instanceof Error ? error.message : String(error) };
  }
}

// Register the server's notification categories so its categoryId values
// put action buttons on alerts. Failure is logged, not fatal: the alert still
// shows, only without buttons. Android has no buttons: the native service draws
// its alerts and a tap opens the route, so nothing there would use a category.
export async function syncNotificationCategories(config: AppConfig): Promise<void> {
  if (Platform.OS === 'android') return;
  try {
    const categories = await fetchPushCategories(config);
    await Promise.all(
      categories.map((category) =>
        Notifications.setNotificationCategoryAsync(
          category.id,
          category.actions.map((action) => ({
            identifier: action.id,
            buttonTitle: action.title,
            textInput: action.text_input
              ? { placeholder: action.text_input.placeholder, submitButtonTitle: action.text_input.submit_title }
              : undefined,
            options: {
              isDestructive: action.destructive,
              opensAppToForeground: action.opens_app,
              isAuthenticationRequired: false,
            },
          })),
        ),
      ),
    );
  } catch (error) {
    console.warn('notification categories not registered', error);
  }
}

const openQueue = new OpenQueue({ get: SecureStore.getItemAsync, set: SecureStore.setItemAsync, remove: SecureStore.deleteItemAsync });
export async function flushNotificationOpens(): Promise<void> {
  await openQueue.flush(async ({ baseUrl, ...record }) => {
    const controller = new AbortController(); const timer = setTimeout(() => controller.abort(), 5000);
    try {
      const response = await fetch(`${baseUrl}/api/notifications/opened`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(record), signal: controller.signal });
      return response.ok || response.status === 403 || response.status === 404;
    } finally { clearTimeout(timer); }
  });
}

type NotificationData = { route?: unknown; request_id?: unknown; kind?: unknown; open?: unknown; delivery_id?: unknown; open_proof?: unknown; request?: unknown };

// A mutation alert carries the request it is about; remembering it here is
// what lets the review screen render the moment the alert is tapped, with
// no network. Called for alerts received while running and for the one tapped.
export function seedFromNotification(notification: Notifications.Notification | null | undefined): void {
  seedMutationRequestFromNotification(notification?.request.content.data);
}

function dataOf(response: Notifications.NotificationResponse | null | undefined): NotificationData {
  return (response?.notification.request.content.data as NotificationData | undefined) ?? {};
}

// The server puts the screen to open under data.route (see mutationNotification
// in the Go app).
export function routeFromNotification(response: Notifications.NotificationResponse | null | undefined): string | null {
  const data = dataOf(response);
  return typeof data.route === 'string' && data.route.startsWith('/') ? data.route : null;
}

export type NotificationOutcome = { route: string | null; message?: string; recorded?: Promise<boolean> };

// What to do with a tap or an action button. Approve/Deny on a mutation
// alert call the review API directly (the button does not open the app);
// everything else opens the notification's route. A reply action's text
// comes back in response.userText; it has no server endpoint yet, so it
// opens the route with the text reported, rather than being dropped.
export async function handleNotificationResponse(
  config: AppConfig,
  response: Notifications.NotificationResponse,
): Promise<NotificationOutcome> {
  const data = dataOf(response);
  const route = routeFromNotification(response);
  const action = response.actionIdentifier;
  seedFromNotification(response.notification);
  if (data.kind === 'timeline_notification') {
    // Open immediately; telemetry must never gate source navigation on a network.
    const link = notificationOpenLink(data.open);
    const flow = await prepareNotificationOpen(
      () => link ? openDeepLink(link).then(() => true) : Promise.resolve(false),
      () => typeof data.delivery_id === 'string' && typeof data.open_proof === 'string'
        ? openQueue.add({ delivery_id: data.delivery_id, open_proof: data.open_proof, baseUrl: config.baseUrl })
        : Promise.resolve(),
    );
    void flow.recorded.then((saved) => {
      if (saved) void flushNotificationOpens().catch((error) => console.warn('notification open will retry', error));
    });
    return { route: flow.sourceOpened ? null : route, recorded: flow.recorded };
  }
  const requestId = typeof data.request_id === 'string' ? data.request_id : null;
  if (requestId && (action === 'approve' || action === 'deny')) {
    try {
      if (action === 'approve') {
        rememberMutationRequest(await approveMutationRequest(config, requestId));
        return { route: null, message: 'Approved from the notification.' };
      }
      rememberMutationRequest(await rejectMutationRequest(config, requestId, 'Denied from the notification.'));
      return { route: null, message: 'Denied from the notification.' };
    } catch (error) {
      // The decision did not land; open the review screen so it can be made there.
      return { route: route ?? `/mutations/${requestId}`, message: error instanceof Error ? error.message : String(error) };
    }
  }
  if (requestId && action === 'undo') {
    // The quiet alert after a policy-approved change ran.
    try {
      rememberMutationRequest(await undoMutationRequest(config, requestId));
      return { route: null, message: 'Undone from the notification.' };
    } catch (error) {
      return { route: route ?? `/mutations/${requestId}`, message: error instanceof Error ? error.message : String(error) };
    }
  }
  if (action === 'reply' && typeof response.userText === 'string') {
    return { route, message: `Reply captured: ${response.userText}` };
  }
  return { route };
}

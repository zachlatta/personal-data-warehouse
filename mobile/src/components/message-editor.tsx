import { useEffect, useRef, useState, type ReactNode } from 'react';
import { StyleSheet, TextInput } from 'react-native';

import { ComposeMeta } from '@/components/compose-meta';
import { ThemedText } from '@/components/themed-text';
import { Palette } from '@/constants/theme';
import { useReviewDraftState } from '@/hooks/use-review-draft-state';
import { useTheme } from '@/hooks/use-theme';
import type { Mutation } from '@/lib/api';
import type { MessageEditFields } from '@/lib/mutation-review';

const MESSAGE_MAX = 4000;

export type MessageCardProps = {
  mutation: Mutation;
  pending?: boolean;
  busy?: boolean;
  onSave?: (fields: MessageEditFields) => Promise<void>;
  // Unsaved text is reported up: Approve sends the stored message, so the
  // screen saves this on the way to sending.
  onPendingChange?: (fields: MessageEditFields | null) => void;
  requestReason?: string;
  // The screen's scroll lock: not focusable while the page moves.
  locked?: boolean;
  // The request's only message: drawn on the page itself, not as a card on
  // it, so the draft gets the screen's full width.
  alone?: boolean;
};

// The words of a proposed Slack message or text. They are editable while the
// request is pending and save through the shared edit route, so the edit is on
// the server before approval: approval sends what is stored, never what is on
// screen. Once the request is decided the children are shown instead.
export function MessageEditor({
  mutation,
  stored,
  pending: requestPending = mutation.status === 'pending_review',
  busy = false,
  onSave,
  onPendingChange,
  locked,
  noun,
  hint,
  caption = false,
  surface,
  children,
}: Pick<MessageCardProps, 'mutation' | 'pending' | 'busy' | 'onSave' | 'onPendingChange' | 'locked'> & {
  stored: string;
  // What the length error calls these messages.
  noun: string;
  hint: string;
  // Attachments are sent with it, so the words may be empty.
  caption?: boolean;
  surface: string;
  children: ReactNode;
}) {
  const theme = useTheme();
  const pending = requestPending && mutation.status === 'pending_review';
  const editable = pending && !!onSave;
  const [text, setText] = useReviewDraftState(`${mutation.request_id}:${mutation.id}:text`, stored, stored, pending);
  const [error, setError] = useState('');
  const [saved, setSaved] = useState(false);
  const [focused, setFocused] = useState(false);
  const dirty = text.trim() !== stored.trim();
  // The callback is held in a ref: the parent passes a fresh closure every
  // render, and keying the effects on it made each report re-render the
  // parent, which re-reported — an update loop on the first keystroke.
  const report = useRef(onPendingChange);
  useEffect(() => {
    report.current = onPendingChange;
  }, [onPendingChange]);
  const unsavedText = editable && dirty && (caption || text.trim()) ? text.trim() : null;
  useEffect(() => {
    report.current?.(unsavedText !== null ? { text: unsavedText } : null);
  }, [unsavedText]);
  useEffect(() => {
    const reporter = report;
    return () => reporter.current?.(null);
  }, []);
  const save = async () => {
    if (!onSave) return;
    const trimmed = text.trim();
    if (!trimmed && !caption) { setError('The message cannot be empty.'); return; }
    if (trimmed.length > MESSAGE_MAX) { setError(`${noun} are at most ${MESSAGE_MAX} characters.`); return; }
    setError('');
    try {
      await onSave({ text: trimmed });
      setSaved(true);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };
  if (!editable) return children;
  return (
    <>
      <TextInput
        accessibilityLabel={caption ? 'Optional caption' : 'Message text'}
        placeholder={caption ? 'Optional caption' : undefined}
        placeholderTextColor={theme.textSecondary}
        value={text}
        onChangeText={(value) => { setText(value); setSaved(false); }}
        editable={!busy && (focused || !locked)}
        onFocus={() => setFocused(true)}
        onBlur={() => setFocused(false)}
        multiline
        autoCapitalize="sentences"
        autoCorrect
        maxLength={MESSAGE_MAX}
        style={[styles.input, { color: theme.text, backgroundColor: surface, borderColor: dirty ? Palette.warning : '#8A878444' }]}
      />
      <ComposeMeta
        hint={dirty ? 'Edited. Send saves it first.' : saved ? 'Saved. Send sends this text.' : hint}
        length={text.length}
        max={MESSAGE_MAX}
        dirty={dirty}
        busy={busy}
        onSave={() => { void save(); }}
      />
      {error ? <ThemedText type="small" style={styles.error}>{error}</ThemedText> : null}
    </>
  );
}

const styles = StyleSheet.create({
  input: { minHeight: 110, borderRadius: 10, padding: 12, borderWidth: 1, fontSize: 16, lineHeight: 22, textAlignVertical: 'top' },
  error: { color: Palette.danger },
});

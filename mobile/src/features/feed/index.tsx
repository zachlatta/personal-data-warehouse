// The Feed tab (docs/feed.md). Everything the app needs is in this
// directory; it hooks in through two route files that re-export the screens,
// one line in src/app/(tabs)/_layout.tsx and a few in src/app/_layout.tsx
// (docs/feed.md lists each one under removing the Feed).
import type { ColorValue } from 'react-native';

import { Icon } from '@/components/icon';

// The off switch: false hides the tab (the route stays reachable by URL only).
export const FEED_ENABLED = true;

export const feedTabOptions = {
  title: 'Feed',
  href: FEED_ENABLED ? undefined : null,
  tabBarIcon: ({ color, size }: { color: ColorValue; size: number }) => <Icon name="newspaper" tintColor={color} size={size} />,
};

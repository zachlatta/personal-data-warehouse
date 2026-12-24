import type { GmailEmailAttachment } from './mutation-review';

export function attachmentPreviewKind(contentType: string, platform: string): 'image' | 'text' | 'pdf' | 'external' {
  const mime = contentType.split(';')[0].trim().toLowerCase();
  if (['image/png', 'image/jpeg', 'image/gif', 'image/webp', 'image/heic'].includes(mime)) return 'image';
  if (mime === 'text/plain' || mime === 'text/csv' || mime === 'application/json') return 'text';
  if (mime === 'application/pdf' && platform === 'ios') return 'pdf';
  return 'external';
}

export function attachmentFilename(filename: string): string {
  const name = filename.split(/[\\/]/).pop()?.replace(/[\u0000-\u001f\u007f]/g, '').trim();
  return !name || name === '.' || name === '..' ? 'attachment' : name;
}

// The bytes of the file on the page: carried by the review, or read now. A file
// that is no longer the one the reviewer was shown is refused.
export async function attachmentBytes(
  shown: GmailEmailAttachment,
  read: () => Promise<GmailEmailAttachment>,
): Promise<string> {
  if (shown.data_base64 !== undefined) return shown.data_base64;
  const file = await read();
  const data = file.data_base64 ?? '';
  const size = data.length / 4 * 3 - (data.endsWith('==') ? 2 : data.endsWith('=') ? 1 : 0);
  if (file.filename !== shown.filename || size !== shown.size_bytes) {
    throw new Error('This file changed since the request was opened. Reopen the request.');
  }
  return data;
}

// Each viewer owns an isolated cache directory, never a shared filename. In
// particular, two proposal variants can attach different bytes under one name.
export function prepareAttachment(attachment: { filename: string; data_base64: string }, storage: {
  write: (filename: string, base64: string) => string;
  remove: () => void;
}): { uri: string; dispose: () => void } {
  try {
    return { uri: storage.write(attachmentFilename(attachment.filename), attachment.data_base64), dispose: storage.remove };
  } catch (error) {
    storage.remove();
    throw error;
  }
}

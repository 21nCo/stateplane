const encoder = new TextEncoder();

/** The lowercase hex SHA-256 of `content`'s UTF-8 bytes. */
export async function sha256Hex(content: string): Promise<string> {
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', encoder.encode(content)));
  return Array.from(digest, byte => byte.toString(16).padStart(2, '0')).join('');
}

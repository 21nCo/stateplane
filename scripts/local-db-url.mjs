/**
 * The loopback URL of the local development database. It is assembled from
 * parts so that no source file holds a database URL with credentials in it.
 */
export function localDatabaseUrl(password, { port = process.env.STATEPLANE_LOCAL_DB_PORT || '55432', database = 'stateplane' } = {}) {
  const url = new URL('postgres://127.0.0.1');
  url.username = 'stateplane';
  url.password = encodeURIComponent(password);
  url.port = String(port);
  url.pathname = `/${database}`;
  return url.href;
}

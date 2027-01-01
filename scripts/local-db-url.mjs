/**
 * The loopback URL of the local development database. It is assembled from
 * parts so that no source file holds a database URL with credentials in it.
 */
export function localDatabaseUrl(password, { port = process.env.STATEPLANE_LOCAL_DB_PORT || '55432', database = 'stateplane' } = {}) {
  // The URL setter drops an invalid port, and the driver then uses 5432.
  if (!/^\d{1,5}$/.test(String(port)) || Number(port) < 1 || Number(port) > 65535)
    throw new Error('STATEPLANE_LOCAL_DB_PORT must be a TCP port');
  const url = new URL('postgres://127.0.0.1');
  url.username = 'stateplane';
  url.password = encodeURIComponent(password);
  url.port = String(port);
  url.pathname = `/${database}`;
  return url.href;
}

/** Exact operator-managed origins; redirects must also be disabled by the caller. */
export function webhookTarget(url: string, origins: string): URL {
  const target = new URL(url);
  const allowed = origins
    .split(',')
    .map((origin) => origin.trim())
    .filter(Boolean);
  if (
    target.protocol !== 'https:' ||
    target.username ||
    target.password ||
    !allowed.includes(target.origin)
  )
    throw new Error('Webhook origin is not allowed');
  return target;
}

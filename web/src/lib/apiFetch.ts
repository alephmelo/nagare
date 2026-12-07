type OnUnauthorized = () => void;

let apiKey: string | null = null;
let revision = 0;
let onUnauthorized: OnUnauthorized | null = null;

export function setAPIKey(key: string | null) {
  apiKey = key;
  revision++;
}

export function registerUnauthorizedHandler(handler: OnUnauthorized) {
  onUnauthorized = handler;
  return () => {
    if (onUnauthorized === handler) onUnauthorized = null;
  };
}

export async function apiFetch(
  input: RequestInfo | URL,
  init: RequestInit = {}
): Promise<Response> {
  const request = input instanceof Request ? input : undefined;
  const target = new URL(input instanceof Request ? input.url : input, window.location.href);
  if (target.origin !== window.location.origin) return fetch(input, init);

  const headers = new Headers(init.headers ?? request?.headers);
  if (apiKey) headers.set("Authorization", `Bearer ${apiKey}`);
  const requestRevision = revision;
  const response = await fetch(input, { ...init, headers });
  if (
    response.status === 401 &&
    requestRevision === revision &&
    !(init.signal ?? request?.signal)?.aborted
  ) {
    onUnauthorized?.();
  }
  return response;
}

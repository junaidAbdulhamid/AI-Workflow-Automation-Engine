export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
    public details?: unknown,
  ) {
    super(message);
  }
}

export async function call<T>(
  url: string,
  method = "GET",
  body?: unknown,
  headers?: HeadersInit,
): Promise<T> {
  const merged = new Headers(headers);
  if (body !== undefined) merged.set("Content-Type", "application/json");
  const response = await fetch(url, {
    method,
    headers: merged,
    body: body === undefined ? undefined : JSON.stringify(body),
    cache: "no-store",
  });
  const text = await response.text();
  let data;
  try {
    data = text ? JSON.parse(text) : undefined;
  } catch {
    throw new ApiError(
      response.status,
      "Engine returned an unexpected response",
    );
  }
  if (!response.ok)
    throw new ApiError(
      response.status,
      data?.error?.message ??
        data?.message ??
        `Request failed (${response.status})`,
      data?.error?.details,
    );
  return data as T;
}

export const api = <T>(
  path: string,
  method?: string,
  body?: unknown,
  headers?: HeadersInit,
) => call<T>(`/api/engine${path}`, method, body, headers);

export const terminal = (state: string) =>
  [
    "COMPLETED",
    "FAILED",
    "CANCELED",
    "CANCELLED",
    "TERMINATED",
    "TIMED_OUT",
    "START_FAILED",
    "NOT_FOUND",
  ].includes(state);

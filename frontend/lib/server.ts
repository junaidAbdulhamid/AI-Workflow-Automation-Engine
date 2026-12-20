import { randomBytes } from "node:crypto";
import type { NextRequest } from "next/server";

export const cookieName = "workflow_session";
type SessionMap = Map<string, { token: string; expiry: number }>;
const shared = globalThis as typeof globalThis & {
  workflowSessions?: SessionMap;
};
const sessions = (shared.workflowSessions ??= new Map());
const maxAge = 8 * 3600;

export function storeSession(token: string) {
  const now = Date.now();
  for (const [key, value] of sessions)
    if (value.expiry <= now) sessions.delete(key);
  if (sessions.size >= 500) sessions.delete(sessions.keys().next().value!);
  const key = randomBytes(32).toString("hex");
  sessions.set(key, { token, expiry: now + maxAge * 1000 });
  return { key, maxAge };
}

export function readSession(request: NextRequest) {
  const key = request.cookies.get(cookieName)?.value;
  const entry = key && sessions.get(key);
  return entry && entry.expiry > Date.now() ? entry.token : undefined;
}

export function clearSession(request: NextRequest) {
  sessions.delete(request.cookies.get(cookieName)?.value ?? "");
}

export function sameOrigin(request: NextRequest) {
  const origin = process.env.FRONTEND_ORIGIN ?? request.nextUrl.origin;
  return request.headers.get("origin") === origin;
}

export function upstream(path: string, token: string, init?: RequestInit) {
  const url = new URL(
    path,
    process.env.ENGINE_API_URL ?? "http://127.0.0.1:8000",
  );
  const headers = new Headers(init?.headers);
  headers.set("Authorization", `Bearer ${token}`);
  return fetch(url, { ...init, headers, cache: "no-store", redirect: "error" });
}

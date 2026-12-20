import { NextRequest } from "next/server";
import { readSession, sameOrigin, upstream } from "../../../../lib/server";

export const runtime = "nodejs";
const routes =
  /^\/(?:activities|workflows(?:\/(?:validate|[\da-f-]+(?:\/execute)?))?|approvals|executions(?:\/usage|\/[\da-f-]+(?:\/(?:nodes|result|events|inspection|cancel|approvals\/[a-z][a-z0-9_-]*(?:\/decision)?))?)?)$/;

async function proxy(
  request: NextRequest,
  { params }: { params: Promise<{ path: string[] }> },
) {
  const token = readSession(request);
  if (!token)
    return Response.json({ message: "Sign in required" }, { status: 401 });
  const path = "/" + (await params).path.join("/");
  if (!routes.test(path)) return new Response(null, { status: 404 });
  if (request.method === "POST" && !sameOrigin(request))
    return new Response(null, { status: 403 });
  const headers = new Headers();
  for (const name of ["content-type", "idempotency-key", "last-event-id"]) {
    const value = request.headers.get(name);
    if (value) headers.set(name, value);
  }
  try {
    const result = await upstream(path + request.nextUrl.search, token, {
      method: request.method,
      headers,
      signal: request.signal,
      body: request.method === "POST" ? await request.text() : undefined,
    });
    return new Response(result.body, {
      status: result.status,
      headers: {
        "Content-Type":
          result.headers.get("Content-Type") ?? "application/json",
        "Cache-Control": "no-store",
        "X-Accel-Buffering": "no",
      },
    });
  } catch {
    return Response.json({ message: "Engine unavailable" }, { status: 503 });
  }
}

export const GET = proxy;
export const POST = proxy;

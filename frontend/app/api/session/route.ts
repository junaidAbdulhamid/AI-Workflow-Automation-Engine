import { NextRequest, NextResponse } from "next/server";
import {
  clearSession,
  cookieName,
  readSession,
  sameOrigin,
  storeSession,
  upstream,
} from "../../../lib/server";

export const runtime = "nodejs";

export async function GET(request: NextRequest) {
  const token = readSession(request);
  if (!token)
    return NextResponse.json({ message: "Sign in required" }, { status: 401 });
  try {
    const result = await upstream("/identity", token);
    return new NextResponse(result.body, {
      status: result.status,
      headers: {
        "Content-Type": "application/json",
        "Cache-Control": "no-store",
      },
    });
  } catch {
    return NextResponse.json(
      { message: "Engine unavailable" },
      { status: 503 },
    );
  }
}

export async function POST(request: NextRequest) {
  if (!sameOrigin(request)) return new NextResponse(null, { status: 403 });
  try {
    const { token } = await request.json();
    if (
      typeof token !== "string" ||
      token.length < 32 ||
      token.length > 512 ||
      /[^!-~]/.test(token)
    ) {
      return NextResponse.json(
        { message: "Enter a valid development token" },
        { status: 422 },
      );
    }
    const check = await upstream("/identity", token);
    if (!check.ok)
      return NextResponse.json(
        { message: "Engine rejected the development token" },
        { status: check.status },
      );
    clearSession(request);
    const session = storeSession(token);
    const response = NextResponse.json(await check.json());
    response.cookies.set(cookieName, session.key, {
      httpOnly: true,
      sameSite: "strict",
      secure: request.nextUrl.protocol === "https:",
      path: "/",
      maxAge: session.maxAge,
    });
    return response;
  } catch {
    return NextResponse.json(
      { message: "Unable to connect to the engine" },
      { status: 503 },
    );
  }
}

export async function DELETE(request: NextRequest) {
  if (!sameOrigin(request)) return new NextResponse(null, { status: 403 });
  clearSession(request);
  const response = new NextResponse(null, { status: 204 });
  response.cookies.delete(cookieName);
  return response;
}

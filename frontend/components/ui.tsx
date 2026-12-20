"use client";

import { useState } from "react";
import {
  AlertCircle,
  ArrowUpRight,
  Boxes,
  Inbox,
  LoaderCircle,
} from "lucide-react";
import type { ReactNode } from "react";
import { ApiError } from "../lib/api";
import type { ObjectData } from "../lib/contracts";

export function Heading({
  label,
  title,
  description,
  children,
}: {
  label?: string;
  title: string;
  description?: string;
  children?: ReactNode;
}) {
  return (
    <header className="page-heading">
      <div>
        {label && <div className="eyebrow">{label}</div>}
        <h1>{title}</h1>
        {description && <p>{description}</p>}
      </div>
      {children && <div className="actions">{children}</div>}
    </header>
  );
}

export function Empty({
  title,
  children,
  icon = "inbox",
}: {
  title: string;
  children?: ReactNode;
  icon?: "inbox" | "boxes";
}) {
  const Icon = icon === "boxes" ? Boxes : Inbox;
  return (
    <div className="empty">
      <span className="empty-icon">
        <Icon size={20} />
      </span>
      <strong>{title}</strong>
      {children && <div>{children}</div>}
    </div>
  );
}

export function Busy() {
  return (
    <div className="empty" role="status">
      <LoaderCircle className="animate-spin" size={20} /> Loading…
    </div>
  );
}

export function ErrorNote({ error }: { error: unknown }) {
  if (!error) return null;
  const detail =
    error instanceof ApiError && Array.isArray(error.details)
      ? (error.details as ObjectData[])
      : [];
  return (
    <div className="error" role="alert">
      <AlertCircle size={17} />
      <div>
        {error instanceof Error ? error.message : String(error)}
        {detail.length > 0 && (
          <ul>
            {detail.map((issue, i) => (
              <li key={i}>
                {String(issue.loc ?? "")} —{" "}
                {String(
                  issue.message ?? issue.msg ?? issue.code ?? "Invalid value",
                )}
              </li>
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}

export function Status({ value }: { value: string }) {
  return (
    <span
      className={`status status-${value.toLowerCase().replaceAll("_", "-")}`}
    >
      <i />
      {value.toLowerCase().replaceAll("_", " ")}
    </span>
  );
}

export function JsonView({ value }: { value: unknown }) {
  return (
    <pre className="json-view">
      {value === undefined || value === null
        ? "Unavailable"
        : JSON.stringify(value, null, 2)}
    </pre>
  );
}

export function JsonEditor({
  label,
  value,
  onCommit,
}: {
  label: string;
  value: unknown;
  onCommit: (value: ObjectData) => void;
}) {
  const encoded = JSON.stringify(value ?? {}, null, 2);
  const [draft, setDraft] = useState<string | null>(null);
  const [error, setError] = useState("");
  return (
    <label className="field">
      {label}
      <textarea
        aria-invalid={!!error}
        spellCheck={false}
        value={draft ?? encoded}
        onChange={(event) => {
          const text = event.target.value;
          setDraft(text);
          try {
            const parsed = parseObject(text);
            onCommit(parsed);
            setError("");
          } catch {
            setError("Enter a valid JSON object");
          }
        }}
        onBlur={() => {
          if (!error) setDraft(null);
        }}
      />
      {error && <small className="field-error">{error}</small>}
    </label>
  );
}

export function parseObject(text: string): ObjectData {
  const value: unknown = JSON.parse(text);
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw new Error("Expected a JSON object");
  return value as ObjectData;
}

export function External({
  href,
  children,
}: {
  href: string;
  children: ReactNode;
}) {
  return (
    <a
      className="button secondary"
      href={href}
      target="_blank"
      rel="noreferrer"
    >
      {children}
      <ArrowUpRight size={15} />
    </a>
  );
}

export function dateText(value?: string | number) {
  return value
    ? new Date(typeof value === "number" ? value * 1000 : value).toLocaleString(
        undefined,
        { dateStyle: "medium", timeStyle: "short" },
      )
    : "—";
}

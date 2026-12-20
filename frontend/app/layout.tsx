import type { Metadata } from "next";
import "./global.css";

export const metadata: Metadata = {
  title: "Workflow Engine",
  description: "Workflow orchestration console",
};

export default function RootLayout({
  children,
}: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}

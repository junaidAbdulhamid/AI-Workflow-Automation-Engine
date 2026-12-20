import { expect, test, type Page } from "@playwright/test";

const id = "20000000-0000-0000-0000-000000000001";
async function signIn(page: Page) {
  await page.goto("/");
  await page
    .getByLabel("Development token")
    .fill("development-token-for-playwright-only");
  const connected = page.waitForResponse(
    (response) =>
      response.url().endsWith("/api/session") &&
      response.request().method() === "POST",
  );
  await page.getByRole("button", { name: "Connect workspace" }).click();
  const response = await connected;
  expect(response.status(), await response.text()).toBe(200);
  await expect(
    page.getByRole("heading", { name: "Recent executions" }),
  ).toBeVisible();
}

test("author a parallel graph and show server validation errors", async ({
  page,
}) => {
  await signIn(page);
  if (process.env.CONSOLE_SCREENSHOT)
    await page.screenshot({
      path: process.env.CONSOLE_SCREENSHOT,
      fullPage: true,
    });
  await page.getByRole("link", { name: "New workflow" }).click();
  await page.getByLabel("Workflow name").fill("browser-example");
  await page.getByRole("button", { name: "Validate", exact: true }).click();
  await expect(
    page.getByRole("alert").filter({ hasText: "Add one or more nodes" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "llm.summarize" }).click();
  await page.getByLabel("text", { exact: true }).fill("First branch");
  await page.getByRole("button", { name: "llm.summarize" }).click();
  await page.getByLabel("text", { exact: true }).fill("Second branch");
  await page.getByRole("button", { name: "Publish version" }).click();
  await expect(
    page.getByRole("heading", { name: "browser-example" }),
  ).toBeVisible();
  await expect(page.locator(".json-view")).toContainText("Second branch");
});

test("inspect an execution, cancel, and reconcile after the event stream reconnects", async ({
  page,
}) => {
  await signIn(page);
  await page.goto(`/executions/${id}`, { waitUntil: "domcontentloaded" });
  await expect(page.getByText("Live updates")).toBeVisible();
  await expect(
    page.locator('.react-flow__node[data-id="first"]'),
  ).toBeVisible();
  await page.getByRole("button", { name: "Load activity history" }).click();
  await page.locator('.react-flow__node[data-id="first"]').click();
  await expect(
    page.getByText("Sample question", { exact: false }),
  ).toBeVisible();
  await expect(page.getByText("retrying", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Cancel execution" }).click();
  await page.getByRole("button", { name: "Confirm cancellation" }).click();
  await expect(page.getByText("Cancellation requested.")).toBeVisible();
  await expect(page.getByText("Execution closed")).toBeVisible();
});

test("submit an edited approval and show only the acknowledged result", async ({
  page,
}) => {
  await signIn(page);
  await page.getByRole("link", { name: "Approvals", exact: true }).click();
  await page.getByRole("button", { name: /review Root workflow/ }).click();
  await page
    .getByLabel("Edited approval content")
    .fill('{"body":"Edited message"}');
  await page.getByRole("button", { name: "Approve", exact: true }).click();
  await expect(page.getByText("approved", { exact: true })).toBeVisible();
  await expect(page.getByText("No pending approvals")).toBeVisible();
});

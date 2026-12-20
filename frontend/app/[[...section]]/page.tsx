import { Console } from "../../components/console";

export default async function Page({
  params,
  searchParams,
}: {
  params: Promise<{ section?: string[] }>;
  searchParams: Promise<Record<string, string | string[] | undefined>>;
}) {
  return (
    <Console route={(await params).section ?? []} query={await searchParams} />
  );
}

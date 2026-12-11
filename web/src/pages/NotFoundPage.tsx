import { Link } from "react-router";
import { PageHeader } from "../app/Page";
import { Empty } from "../ui/States";

export function NotFoundPage() {
  return (
    <>
      <PageHeader title="Page not found" />
      <Empty title="There is no view at this address." action={<Link to="/">Go to the overview</Link>} />
    </>
  );
}

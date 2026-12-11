import { useState, type FormEvent } from "react";
import { Link } from "react-router";
import { useMessages } from "../api/queries";
import { MESSAGE_FLAGS, MESSAGE_SORTS, MESSAGE_STATES, type MessageFlag, type MessageSort, type MessageState, type MessageSummary } from "../api/types";
import { useChainIndex, useCursorPages, useSearchState } from "../app/hooks";
import { PageHeader } from "../app/Page";
import { ProvenanceBadge, Tag } from "../ui/Badge";
import { ChainRefLabel } from "../ui/Entity";
import { CheckboxGroup, FilterBar, SelectField } from "../ui/Field";
import { formatDuration, formatInt, humanize, truncateMiddle } from "../ui/format";
import { CopyableHash } from "../ui/Hash";
import { RelativeTime } from "../ui/RelativeTime";
import { StatusPill } from "../ui/StatusPill";
import { useNow } from "../ui/clock";
import { EmptyRows, EntityTable, type Column, type SortState } from "../ui/Table";

const SORT_LABEL: Record<MessageSort, string> = {
  sentAt_desc: "Newest sent first",
  sentAt_asc: "Oldest sent first",
  updatedAt_desc: "Recently updated first",
};

function SearchBox({ value, onSubmit }: { value: string; onSubmit: (v: string) => void }) {
  const [draft, setDraft] = useState(value);
  const [synced, setSynced] = useState(value);
  if (synced !== value) {
    setSynced(value);
    setDraft(value);
  }
  const submit = (e: FormEvent) => {
    e.preventDefault();
    onSubmit(draft.trim().toLowerCase().slice(0, 128));
  };
  return (
    <form className="field field--search" onSubmit={submit} role="search">
      <label className="field__label" htmlFor="message-search">
        Search
      </label>
      <div className="field__inline">
        <input
          id="message-search"
          className="field__control"
          type="search"
          placeholder="Message id, transaction hash or address"
          value={draft}
          maxLength={128}
          onChange={(e) => setDraft(e.target.value)}
        />
        <button type="submit" className="button">
          Search
        </button>
      </div>
    </form>
  );
}

export function MessagesPage() {
  const search = useSearchState();
  const sourceSelector = search.get("sourceSelector");
  const destSelector = search.get("destSelector");
  const states = search.getAll("state") as MessageState[];
  const flags = search.getAll("flag") as MessageFlag[];
  const q = search.get("q");
  const sort = (search.get("sort") || "sentAt_desc") as MessageSort;
  const { list } = useChainIndex();
  const now = useNow();
  const pages = useCursorPages(search.params.toString());
  const messages = useMessages({
    sourceSelector: sourceSelector || undefined,
    destSelector: destSelector || undefined,
    state: states,
    flag: flags,
    q: q || undefined,
    sort,
    limit: 50,
    cursor: pages.cursor,
  });
  const chainOptions = list.map((c) => ({ value: c.selector, label: c.displayName }));
  const tableSort: SortState | undefined =
    sort === "sentAt_asc" ? { id: "sent", dir: "asc" } : sort === "sentAt_desc" ? { id: "sent", dir: "desc" } : undefined;

  const columns: Column<MessageSummary>[] = [
    {
      id: "lane",
      header: "Lane",
      cell: (m) => (
        <span className="lane">
          <ChainRefLabel chain={m.source} />
          <span className="lane__arrow" aria-label="to">
            →
          </span>
          <ChainRefLabel chain={m.dest} />
        </span>
      ),
    },
    {
      id: "state",
      header: "State",
      cell: (m) => (
        <span className="cluster">
          <StatusPill value={m.state} />
          <ProvenanceBadge provenance={m.stateProvenance} />
        </span>
      ),
    },
    {
      id: "flags",
      header: "Flags",
      cell: (m) =>
        m.flags.length ? (
          <span className="cluster">
            {m.flags.map((f) => (
              <Tag key={f} tone={f === "stalled" ? "crit" : f === "delayed" || f === "reorged" ? "warn" : "neutral"}>
                {humanize(f)}
              </Tag>
            ))}
          </span>
        ) : (
          <span className="muted">–</span>
        ),
    },
    { id: "seq", header: "Seq", align: "end", cell: (m) => <span className="num">{formatInt(m.sequenceNumber)}</span> },
    {
      id: "sender",
      header: "Sender",
      cell: (m) => (m.sender ? <CopyableHash value={m.sender} label="sender address" /> : <span className="muted">Send not observed</span>),
    },
    {
      id: "sent",
      header: "Sent",
      sortValue: (m) => m.orderingTime,
      cell: (m) => (m.sentAt ? <RelativeTime iso={m.sentAt} /> : <span className="muted">Not observed</span>),
    },
    {
      id: "latency",
      header: "End to end",
      align: "end",
      cell: (m) => (
        <span className="num">
          {m.sentAt === null ? (
            <span className="muted">–</span>
          ) : m.executedAt !== null ? (
            formatDuration((Date.parse(m.executedAt) - Date.parse(m.sentAt)) / 1000)
          ) : (
            <span className="muted">{formatDuration((now - Date.parse(m.sentAt)) / 1000)} so far</span>
          )}
        </span>
      ),
    },
  ];

  return (
    <>
      <PageHeader title="Messages" description="Cross-chain messages, newest first. Filter by lane, state and flags, or search by id, transaction hash or address." />
      <FilterBar active={search.active} onReset={search.clear}>
        <SearchBox value={q} onSubmit={(v) => search.set("q", v)} />
        <SelectField label="Source" value={sourceSelector} onChange={(v) => search.set("sourceSelector", v)} options={chainOptions} allLabel="Any source" />
        <SelectField label="Destination" value={destSelector} onChange={(v) => search.set("destSelector", v)} options={chainOptions} allLabel="Any destination" />
        <SelectField
          label="Order"
          value={sort}
          onChange={(v) => search.set("sort", v === "sentAt_desc" ? "" : v)}
          options={MESSAGE_SORTS.map((v) => ({ value: v, label: SORT_LABEL[v] }))}
          allLabel={null}
        />
        <CheckboxGroup legend="State" options={MESSAGE_STATES.map((s) => ({ value: s, label: humanize(s) }))} values={states} onChange={(v) => search.set("state", v)} />
        <CheckboxGroup legend="Flags" options={MESSAGE_FLAGS.map((f) => ({ value: f, label: humanize(f) }))} values={flags} onChange={(v) => search.set("flag", v)} />
      </FilterBar>
      <EntityTable
        label="Messages"
        entity={{
          kind: "message",
          header: "Message",
          dataSource: (m) => m.dataSource,
          identity: (m) => (
            <Link to={`/messages/${m.messageId}`} className="code" title={m.messageId}>
              {truncateMiddle(m.messageId, 10, 6)}
            </Link>
          ),
        }}
        columns={columns}
        rows={messages.data?.items}
        rowKey={(m) => m.messageId}
        status={messages.status}
        error={messages.error}
        onRetry={() => void messages.refetch()}
        fetching={messages.isFetching && !messages.isPending}
        sort={tableSort}
        onSortChange={(s) => search.set("sort", s.dir === "asc" ? "sentAt_asc" : "")}
        rowTone={(m) => (m.state === "failed" || m.flags.includes("stalled") ? "crit" : undefined)}
        pagination={{
          page: pages.page,
          hasPrevious: pages.hasPrevious,
          hasNext: Boolean(messages.data?.nextCursor),
          onPrevious: pages.previous,
          onNext: () => pages.next(messages.data?.nextCursor),
        }}
        empty={
          <EmptyRows
            title={
              messages.data?.nextCursor
                ? "No matching messages on this page"
                : search.active
                  ? "No messages match these filters"
                  : "No messages yet"
            }
            action={
              search.active ? (
                <button type="button" className="button" onClick={search.clear}>
                  Clear filters
                </button>
              ) : undefined
            }
          >
            {messages.data?.nextCursor
              ? "The server examined part of the list and found none here; more remain. Use Next to continue."
              : search.active
                ? "Try a wider lane or state selection."
                : "Messages appear once a lane sends one."}
          </EmptyRows>
        }
      />
    </>
  );
}

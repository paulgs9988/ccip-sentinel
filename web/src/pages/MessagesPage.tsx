import { useState, type FormEvent } from "react";
import { Link } from "react-router";
import { useMessages } from "../api/queries";
import { MESSAGE_FLAGS, MESSAGE_SORTS, MESSAGE_STATES, type MessageFlag, type MessageSort, type MessageState, type MessageSummary } from "../api/types";
import { hasNextPage, useChainIndex, useSearchState } from "../app/hooks";
import { PageHeader } from "../app/Page";
import { ProvenanceBadge, Tag } from "../ui/Badge";
import { ChainRefLabel } from "../ui/Entity";
import { CheckboxGroup, FilterBar, SelectField } from "../ui/Field";
import { formatDuration, formatInt, humanize, truncateMiddle } from "../ui/format";
import { CopyableHash } from "../ui/Hash";
import { RelativeTime } from "../ui/RelativeTime";
import { StatusPill } from "../ui/StatusPill";
import { useNow } from "../ui/clock";
import { assessmentText } from "./shared";
import { EmptyRows, EntityTable, type Column, type SortState } from "../ui/Table";
import type { PresetDefinition } from "./MessagePresetPage";

const SORT_LABEL: Record<MessageSort, string> = {
  sentAt_desc: "Newest sent first",
  sentAt_asc: "Oldest sent first",
  updatedAt_desc: "Recently updated first",
};

/** What the q parameter accepts: 32 bytes of hex (a message id or transaction hash) or 20 bytes (an address) (ARCHITECTURE.md 28.2). */
const SEARCH_PATTERN = /^0x([0-9a-f]{40}|[0-9a-f]{64})$/;

function SearchBox({ value, onSubmit, disabled = false }: { value: string; onSubmit: (v: string) => void; disabled?: boolean }) {
  const [draft, setDraft] = useState(value);
  const [synced, setSynced] = useState(value);
  const [invalid, setInvalid] = useState(false);
  if (synced !== value) {
    setSynced(value);
    setDraft(value);
    setInvalid(false);
  }
  const submit = (e: FormEvent) => {
    e.preventDefault();
    // Lowercased on purpose: addresses are usually copied in their checksum (mixed-case) form, and hashes are sometimes
    // shown in uppercase, while q accepts lowercase hex only. The pattern of q is then applied to the lowercased text,
    // so anything q would still refuse is refused here, and nothing is sent.
    const v = draft.trim().toLowerCase();
    if (v !== "" && !SEARCH_PATTERN.test(v)) {
      setInvalid(true);
      return;
    }
    setInvalid(false);
    onSubmit(v);
  };
  return (
    <form className="field field--search" onSubmit={submit} role="search" noValidate>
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
          disabled={disabled}
          aria-invalid={invalid}
          aria-describedby={invalid ? "message-search-error" : undefined}
          onChange={(e) => {
            setDraft(e.target.value);
            setInvalid(false);
          }}
        />
        <button type="submit" className="button" disabled={disabled}>
          Search
        </button>
      </div>
      {invalid ? (
        <p id="message-search-error" className="field__error" role="alert">
          Enter a message id or transaction hash (0x and 64 hex digits) or an address (0x and 40 hex digits). Nothing was searched.
        </p>
      ) : null}
    </form>
  );
}

function AssessmentCell({ m }: { m: MessageSummary }) {
  if (m.state === "executed") return <span className="muted">Executed</span>;
  const a = m.assessment;
  return (
    <span className="cluster" data-assessment={a.reason}>
      {a.reason === "assessed" ? (
        <span>{m.flags.some((f) => f === "delayed" || f === "stalled") ? "Assessed: late" : "Assessed: not late"}</span>
      ) : (
        <Tag tone="info">{assessmentText(a.reason)}</Tag>
      )}
      <ProvenanceBadge provenance={a.provenance} rule={a.rule} />
    </span>
  );
}

export function MessagesPage({
  title = "Messages",
  description = "Cross-chain messages, newest first. Filter by lane, state and flags, or search by id, transaction hash or address.",
  fixedPreset,
}: {
  title?: string;
  description?: string;
  fixedPreset?: PresetDefinition;
} = {}) {
  const search = useSearchState();
  const sourceSelector = search.get("sourceSelector");
  const destSelector = search.get("destSelector");
  const states = search.getAll("state") as MessageState[];
  const flags = search.getAll("flag") as MessageFlag[];
  const q = search.get("q");
  const sort = (search.get("sort") || "sentAt_desc") as MessageSort;
  // updatedAt_desc follows changes and takes no other filter (ARCHITECTURE.md 28.2).
  const followChanges = sort === "updatedAt_desc";
  const { list } = useChainIndex();
  const now = useNow();
  const cursors = search.getAll("cursor");
  const pageCursor = cursors.at(-1);
  const messages = useMessages(
    followChanges
      ? { sort, limit: 50, cursor: pageCursor }
      : {
          sourceSelector: sourceSelector || undefined,
          destSelector: destSelector || undefined,
          state: states,
          flag: flags,
          q: q || undefined,
          sort,
          limit: 50,
          cursor: pageCursor,
        },
  );
  const setSort = (v: string) => {
    if (v === "updatedAt_desc") search.setMany({ sort: v, q: "", sourceSelector: "", destSelector: "", state: [], flag: [], cursor: [] });
    else search.setMany({ sort: v === "sentAt_desc" ? "" : v, cursor: [] });
  };
  const chainOptions = list.map((c) => ({ value: c.selector, label: c.displayName }));
  const laneFiltered = Boolean(sourceSelector || destSelector);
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
    { id: "assessment", header: "Assessment", cell: (m) => <AssessmentCell m={m} /> },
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
      <PageHeader title={title} description={description} actions={fixedPreset ? <Link to="/messages">Open all messages</Link> : undefined} />
      <FilterBar active={search.active} onReset={search.clear}>
        <SelectField
          label="Order"
          value={sort}
          onChange={setSort}
          options={MESSAGE_SORTS.map((v) => ({ value: v, label: SORT_LABEL[v], disabled: Boolean(fixedPreset) && v === "updatedAt_desc" }))}
          allLabel={null}
          describedBy={fixedPreset ? "message-order-preset-reason" : undefined}
        />
        {fixedPreset ? (
          <p className="muted small" id="message-order-preset-reason">
            Recently updated first is unavailable because it takes no filters, while this named view always has a fixed filter.
          </p>
        ) : null}
        {followChanges ? (
          <p className="muted small" data-filters-unavailable>
            The order &ldquo;{SORT_LABEL.updatedAt_desc}&rdquo; follows changes and takes no filter. Choose another order to filter or search.
          </p>
        ) : (
          <>
            <SearchBox value={q} onSubmit={(v) => search.setMany({ q: v, cursor: [] })} />
            <SelectField label="Source" value={sourceSelector} onChange={(v) => search.setMany({ sourceSelector: v, cursor: [] })} options={chainOptions} allLabel="Any source" />
            <SelectField label="Destination" value={destSelector} onChange={(v) => search.setMany({ destSelector: v, cursor: [] })} options={chainOptions} allLabel="Any destination" />
            <div>
              <CheckboxGroup
                legend="State"
                options={MESSAGE_STATES.map((s) => ({ value: s, label: humanize(s) }))}
                values={states}
                onChange={(v) => search.setMany({ state: v, cursor: [] })}
                disabled={Boolean(fixedPreset?.states.length)}
                describedBy={fixedPreset?.states.length ? "message-state-preset-reason" : undefined}
              />
              {fixedPreset?.states.length ? <p className="muted small" id="message-state-preset-reason">State is fixed by the {fixedPreset.label} view.</p> : null}
            </div>
            <div>
              <CheckboxGroup
                legend="Flags"
                options={MESSAGE_FLAGS.map((f) => ({ value: f, label: humanize(f) }))}
                values={flags}
                onChange={(v) => search.setMany({ flag: v, cursor: [] })}
                disabled={Boolean(fixedPreset?.flags.length)}
                describedBy={fixedPreset?.flags.length ? "message-flags-preset-reason" : undefined}
              />
              {fixedPreset?.flags.length ? <p className="muted small" id="message-flags-preset-reason">Flags are fixed by the {fixedPreset.label} view.</p> : null}
            </div>
          </>
        )}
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
        onSortChange={(s) => search.setMany({ sort: s.dir === "asc" ? "sentAt_asc" : "", cursor: [] })}
        rowTone={(m) => (m.state === "failed" || m.flags.includes("stalled") ? "crit" : undefined)}
        pagination={{
          page: cursors.length + 1,
          hasPrevious: cursors.length > 0,
          hasNext: hasNextPage(messages.data),
          onPrevious: () => search.set("cursor", cursors.slice(0, -1)),
          onNext: () => {
            if (messages.data?.nextCursor !== null && messages.data?.nextCursor !== undefined) search.set("cursor", [...cursors, messages.data.nextCursor]);
          },
        }}
        empty={
          <EmptyRows
            title={
              hasNextPage(messages.data)
                ? "No matching messages on this page"
                : search.active
                ? fixedPreset?.emptyTitle ?? "No messages match these filters"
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
            {hasNextPage(messages.data)
              ? "The server examined part of the list and found none here; more remain. Use Next to continue."
              : fixedPreset
                ? `${fixedPreset.emptyDescription}${laneFiltered ? " on the selected lane." : "."}`
                : search.active
                  ? "Try a wider lane or state selection."
                : "Messages appear once a lane sends one."}
          </EmptyRows>
        }
      />
    </>
  );
}

import type { ReactNode } from "react";
import { Link } from "react-router";
import type { ChainRef, Provenance } from "../api/types";
import { DataSourceBadge, ProvenanceBadge, type DataSourceValue } from "./Badge";

export type EntityKind = "chain" | "lane" | "message" | "reorg" | "incident" | "provider";

/**
 * The identity of a chain-derived entity with its data-source badge (and
 * provenance, when the entity has one). `dataSource` is required on purpose.
 */
export function EntityIdentity({
  kind,
  dataSource,
  provenance,
  children,
}: {
  kind: EntityKind;
  dataSource: DataSourceValue;
  provenance?: Provenance | undefined;
  children: ReactNode;
}) {
  return (
    <span className="entity" data-entity={kind}>
      <span className="entity__name">{children}</span>
      <span className="entity__badges">
        <DataSourceBadge source={dataSource} />
        {provenance ? <ProvenanceBadge provenance={provenance} /> : null}
      </span>
    </span>
  );
}

/** Page header of a detail view. */
export function EntityHeader({
  kind,
  dataSource,
  provenance,
  title,
  eyebrow,
  status,
  children,
}: {
  kind: EntityKind;
  dataSource: DataSourceValue;
  provenance?: Provenance | undefined;
  title: ReactNode;
  /** Link back to the list the entity belongs to. */
  eyebrow?: ReactNode;
  status?: ReactNode;
  children?: ReactNode;
}) {
  return (
    <header className={`entity-header${dataSource === "simulated" ? " is-simulated" : ""}`}>
      {eyebrow ? <div className="entity-header__back">{eyebrow}</div> : null}
      <div className="entity-header__row">
        <h1 className="page-title">
          <EntityIdentity kind={kind} dataSource={dataSource} provenance={provenance}>
            {title}
          </EntityIdentity>
        </h1>
        {status ? <div className="entity-header__status">{status}</div> : null}
      </div>
      {children ? <div className="entity-header__meta">{children}</div> : null}
    </header>
  );
}

/** A compact summary card for one entity. */
export function EntityCard({
  kind,
  dataSource,
  title,
  to,
  status,
  children,
}: {
  kind: EntityKind;
  dataSource: DataSourceValue;
  title: ReactNode;
  to?: string;
  status?: ReactNode;
  children?: ReactNode;
}) {
  return (
    <article className={`entity-card${dataSource === "simulated" ? " is-simulated" : ""}`}>
      <header className="entity-card__head">
        <h3 className="entity-card__title">
          <EntityIdentity kind={kind} dataSource={dataSource}>
            {to ? <Link to={to}>{title}</Link> : title}
          </EntityIdentity>
        </h3>
        {status}
      </header>
      {children ? <div className="entity-card__body">{children}</div> : null}
    </article>
  );
}

/**
 * A chain reference (from a lane or message) with its own data-source badge. A
 * chain the service does not index has no data source of its own: its badge says unknown.
 */
export function ChainRefLabel({ chain }: { chain: ChainRef }) {
  return (
    <EntityIdentity kind="chain" dataSource={chain.dataSource ?? "unknown"}>
      {chain.indexed ? (
        <Link to={`/chains/${chain.selector}`}>{chain.displayName ?? chain.selector}</Link>
      ) : (
        <span title={`Selector ${chain.selector}; not indexed`} data-chain-indexed="false">
          {chain.displayName ?? `Chain ${chain.selector}`}
        </span>
      )}
    </EntityIdentity>
  );
}

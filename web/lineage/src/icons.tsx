import {
  siAirtable, siAmazons3, siAsana, siClerk, siDiscord, siDuckdb, siGithub, siGitlab, siGooglesheets,
  siHubspot, siIntercom, siJira, siLinear, siMailchimp, siMixpanel, siMongodb, siMysql, siNotion,
  siPosthog, siPostgresql, siResend, siSentry, siShopify, siSnowflake, siStripe, siSupabase, siTwilio,
  siZendesk, type SimpleIcon,
} from "simple-icons";
import type { GraphNode } from "./types";

/** A source's mark, by what haul.yaml says the source is: `postgres`, or a connector's name. */
const BRANDS: Record<string, SimpleIcon> = {
  postgres: siPostgresql, postgresql: siPostgresql, duckdb: siDuckdb, motherduck: siDuckdb,
  stripe: siStripe, clerk: siClerk, hubspot: siHubspot, github: siGithub, gitlab: siGitlab,
  shopify: siShopify, notion: siNotion, linear: siLinear, posthog: siPosthog, mysql: siMysql,
  snowflake: siSnowflake, googlesheets: siGooglesheets, sheets: siGooglesheets, intercom: siIntercom,
  zendesk: siZendesk, airtable: siAirtable, jira: siJira, mongodb: siMongodb, supabase: siSupabase,
  sentry: siSentry, discord: siDiscord, resend: siResend, twilio: siTwilio, mixpanel: siMixpanel,
  mailchimp: siMailchimp, asana: siAsana, s3: siAmazons3,
};

function brand(kind: string | undefined): SimpleIcon | undefined {
  if (!kind) return undefined;
  const key = kind.toLowerCase().replace(/[^a-z0-9]/g, "");
  return BRANDS[key];
}

const stroke = { fill: "none", stroke: "currentColor", strokeWidth: 1.6, strokeLinecap: "round", strokeLinejoin: "round" } as const;

const GLYPHS = {
  database: (
    <g {...stroke}>
      <ellipse cx="12" cy="6" rx="7" ry="2.8" />
      <path d="M5 6v6c0 1.5 3.1 2.8 7 2.8s7-1.3 7-2.8V6" />
      <path d="M5 12v6c0 1.5 3.1 2.8 7 2.8s7-1.3 7-2.8v-6" />
    </g>
  ),
  file: (
    <g {...stroke}>
      <path d="M7 3h7l4 4v14H7z" />
      <path d="M14 3v4h4M10 12h5M10 16h5" />
    </g>
  ),
  api: (
    <g {...stroke}>
      <path d="M9 4c-2 0-3 1-3 3v2c0 1.5-1 3-2.5 3C5 12 6 13.5 6 15v2c0 2 1 3 3 3" />
      <path d="M15 4c2 0 3 1 3 3v2c0 1.5 1 3 2.5 3-1.5 0-2.5 1.5-2.5 3v2c0 2-1 3-3 3" />
    </g>
  ),
  table: (
    <g {...stroke}>
      <rect x="4" y="5" width="16" height="14" rx="1.5" />
      <path d="M4 10h16M10 10v9" />
    </g>
  ),
  model: (
    <g {...stroke}>
      <path d="M12 3l8 4.5v9L12 21l-8-4.5v-9z" />
      <path d="M4 7.5l8 4.5 8-4.5M12 12v9" />
    </g>
  ),
  external: (
    <g {...stroke} strokeDasharray="2.5 3">
      <circle cx="12" cy="12" r="8" />
    </g>
  ),
};

function glyphFor(node: GraphNode): keyof typeof GLYPHS {
  if (node.kind === "model") return "model";
  if (node.kind === "external") return "external";
  if (node.kind === "table") return "table";
  if (node.source_kind === "csv") return "file";
  if (node.source_kind === "postgres" || node.source_kind === undefined) return "database";
  return "api";
}

/** The mark for a node: a source's own logo when it has one, a plain glyph otherwise. */
export function NodeIcon({ node, size = 18 }: { node: GraphNode; size?: number }) {
  const known = node.kind === "source" || node.kind === "table" ? brand(node.source_kind) : undefined;
  if (known && node.kind === "source") {
    return (
      <svg viewBox="0 0 24 24" width={size} height={size} role="img" aria-label={known.title}>
        <path d={known.path} fill="currentColor" />
      </svg>
    );
  }
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} aria-hidden="true">
      {GLYPHS[glyphFor(node)]}
    </svg>
  );
}

/** A table's source, as a small logo beside its schema, when the source has one. */
export function SourceMark({ kind, size = 11 }: { kind: string | undefined; size?: number }) {
  const known = brand(kind);
  if (!known) return null;
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} role="img" aria-label={known.title} className="mark">
      <path d={known.path} fill="currentColor" />
    </svg>
  );
}

/** What a source is, in words: its logo's name, or the kind as haul.yaml spells it. */
export function sourceTitle(kind: string | undefined): string | undefined {
  return brand(kind)?.title ?? kind;
}

import { catalogIDPattern, schemaKey } from './api';
import type { Pipeline, Program } from './api';

type Mapping = { id: number; output: string; input: string };

export type PipelineDraftFields = {
  id: string;
  schema: string;
  filterEnabled: boolean;
  filterField: string;
  filterValue: string;
  mappings: Mapping[];
  routes: string;
  aggregateEnabled: boolean;
  aggregateKey: string;
  aggregateValue: string;
  lateness: string;
};

export function initialDraftFields(pipeline: Pipeline | undefined): PipelineDraftFields {
  return {
    id: pipeline?.id ?? '',
    schema: pipeline ? schemaKey({ event_type: pipeline.event_type, version: pipeline.schema_version }) : '',
    filterEnabled: Boolean(pipeline?.program.filter),
    filterField: pipeline?.program.filter?.field ?? '',
    filterValue: pipeline?.program.filter?.equals ?? '',
    mappings: Object.entries(pipeline?.program.map ?? {}).map(([output, input], id) => ({
      id,
      output,
      input,
    })),
    routes: pipeline?.program.routes?.join(', ') ?? '',
    aggregateEnabled: Boolean(pipeline?.program.aggregate),
    aggregateKey: pipeline?.program.aggregate?.key_field ?? '',
    aggregateValue: pipeline?.program.aggregate?.value_field ?? '',
    lateness: String(pipeline?.program.aggregate?.lateness_seconds ?? 30),
  };
}

export function buildProgram(form: PipelineDraftFields): Program {
  const routes = form.routes
    .split(',')
    .map((route) => route.trim())
    .filter(Boolean);
  if (
    (!form.aggregateEnabled && routes.length < 1) ||
    routes.length > 16 ||
    new Set(routes).size !== routes.length ||
    routes.some((route) => !catalogIDPattern.test(route))
  ) {
    throw new Error(
      'Enter up to 16 unique lowercase routes and supply at least one route or an aggregation.',
    );
  }

  const mappings = form.mappings.map(({ output, input }) => [output.trim(), input.trim()] as const);
  if (
    mappings.some(([output, input]) => !catalogIDPattern.test(output) || !catalogIDPattern.test(input)) ||
    new Set(mappings.map(([output]) => output)).size !== mappings.length
  ) {
    throw new Error('Each mapping needs a valid input field and a unique output field.');
  }

  const program: Program = { routes };
  if (form.filterEnabled) {
    if (
      !catalogIDPattern.test(form.filterField.trim()) ||
      new TextEncoder().encode(form.filterValue).length > 1024
    ) {
      throw new Error('Enter a valid filter field and an equality value of at most 1024 bytes.');
    }
    program.filter = { field: form.filterField.trim(), equals: form.filterValue };
  }

  if (mappings.length > 0) program.map = Object.fromEntries(mappings);

  if (form.aggregateEnabled) {
    const key = form.aggregateKey.trim();
    const value = form.aggregateValue.trim();
    const lateness = Number(form.lateness);
    if (
      !catalogIDPattern.test(key) ||
      (value && !catalogIDPattern.test(value)) ||
      !Number.isInteger(lateness) ||
      lateness < 0 ||
      lateness > 3600
    ) {
      throw new Error(
        'Enter a grouping field, an optional numeric field, and lateness between 0 and 3600 seconds.',
      );
    }
    program.aggregate = { key_field: key, value_field: value || undefined, lateness_seconds: lateness };
  }

  return program;
}

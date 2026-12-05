import { useState } from 'react';
import type { Pipeline, SchemaEntry } from './api';
import { PipelineEditor } from './pipeline-editor';

type PipelineListProps = {
  token: string;
  tenantPath: string;
  pipelines: Pipeline[];
  schemas: SchemaEntry[];
  onUpdate: (pipeline: Pipeline) => void;
  readOnly: boolean;
};

export function Pipelines({ token, tenantPath, pipelines, schemas, onUpdate, readOnly }: PipelineListProps) {
  const [selectedPipelineID, setSelectedPipelineID] = useState(pipelines[0]?.id ?? '');
  const [notice, setNotice] = useState('');

  const pipeline = pipelines.find(({ id }) => id === selectedPipelineID);

  function select(id: string) {
    setSelectedPipelineID(id);
    setNotice('');
  }

  return (
    <div className="catalog-grid">
      <section className="panel catalog-list" aria-label="Pipelines">
        <div className="catalog-list-heading">
          <h2>Pipelines</h2>
          {!readOnly && (
            <button
              className="secondary compact"
              aria-pressed={!selectedPipelineID}
              onClick={() => select('')}
            >
              New pipeline
            </button>
          )}
        </div>
        {pipelines.length === 0 && <p className="hint">No pipeline drafts yet.</p>}
        {pipelines.map((entry) => (
          <button
            className="catalog-item"
            key={entry.id}
            aria-pressed={selectedPipelineID === entry.id}
            onClick={() => select(entry.id)}
          >
            <strong>{entry.id}</strong>
            <span>
              {entry.active_version
                ? `${entry.paused ? 'Paused' : 'Active'} · v${entry.active_version}`
                : 'Draft'}
            </span>
          </button>
        ))}
      </section>
      <section className="panel catalog-editor" aria-label="Pipeline details">
        {notice && (
          <p className="notice" role="status">
            {notice}
          </p>
        )}
        {(pipeline || !readOnly) && (
          <PipelineEditor
            key={selectedPipelineID}
            token={token}
            tenantPath={tenantPath}
            pipeline={pipeline}
            schemas={schemas}
            readOnly={readOnly}
            existingIDs={pipelines.map(({ id }) => id)}
            onChange={(entry, message) => {
              onUpdate(entry);
              setSelectedPipelineID((current) => (current === '' && !pipeline ? entry.id : current));
              setNotice(message);
            }}
            clearNotice={() => setNotice('')}
          />
        )}
      </section>
    </div>
  );
}

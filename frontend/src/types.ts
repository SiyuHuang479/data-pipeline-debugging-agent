export interface Dataset { dataset: string; dag_id: string; input_type: string; database_type: string }
export interface Run { dataset: string; dag_id: string; run_id: string; state: string; start_date: string | null; end_date: string | null }
export interface RunsResult { runs: Run[]; errors: { dataset: string | null; message: string }[] }
export interface Metrics { elapsed_seconds?: number; model_attempts?: number; model_retries?: number; tool_executions?: number; tool_errors?: number; investigation_steps?: number; context_compactions?: number | null; goal_redirects?: number | null; stop_reason?: string }
export interface Session { session_id: string; dataset: string; run_id: string; status: string; phase: string; revision: number; runtime_version?: string | null; updated_at?: string | null; metrics: Metrics }
export interface Observation { evidence_id: string; tool_name: string; status: string; arguments: Record<string, unknown> }
export interface Evidence extends Observation { result?: unknown; error?: string }
export interface Chunk { chunk_id: string; title?: string; source?: string; heading_path?: string[]; text?: string; score?: number; document_type?: string; evidence_id: string }
export interface Diagnosis { status: string; root_cause: string; runtime_evidence: { evidence_id: string; observation: string }[]; knowledge_guidance: {chunk_id: string; guidance: string}[]; recommended_actions: string[]; limitations: string[] }
export interface Task { task_id: string; label: string; status: string; evidence_ids: string[] }
export interface Detail extends Session { question?: string; rag_enabled?: boolean; worker_active: boolean; can_pause: boolean; can_resume: boolean; pause_requested: boolean; task_plan: Task[]; goal: { ready?: boolean; gaps?: string[] }; observations: Observation[]; knowledge: Chunk[]; diagnosis: Diagnosis | null; error: string | null }
export interface TraceEvent { seq: number; kind: string; elapsed_seconds: number; name?: string; status?: string; stage?: string; attempt?: number; error_type?: string; step?: number; seconds?: number; [key: string]: unknown }

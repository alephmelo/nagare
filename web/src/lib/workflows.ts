export interface Run {
  ID: string;
  DAGID: string;
  Status: string;
  ExecDate: string;
  TriggerType: string;
  CreatedAt: string;
  CompletedAt?: string;
}

export interface TaskDef {
  ID: string;
  Type: string;
  Command: string;
  DependsOn: string[];
  MapOver?: string;
}

export interface Dag {
  ID: string;
  Schedule: string;
  Description: string;
  Tasks: TaskDef[] | null;
  Paused: boolean;
}

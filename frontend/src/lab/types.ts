export type EvidenceMode = 'LIVE' | 'RECORDED' | 'SIMULATED' | 'NOT VERIFIED';

export interface LabNavItem {
  id: string;
  number: number;
  title: string;
  shortTitle: string;
  modes: EvidenceMode[];
  implemented: boolean;
}

export interface ServiceNodeSpec {
  id: string;
  name: string;
  layer: 'edge' | 'service' | 'data' | 'infra';
  port: string;
  datastore: string;
  tech: string;
  responsibility: string;
  communicatesWith: string[];
  keyPatterns: string[];
  sourcePath: string;
}

export interface EvidenceMatrixRow {
  id: string;
  pillar: string;
  claim: string;
  mode: EvidenceMode;
  measuredOutcome: string;
  sourceFiles: string[];
  testEvidence: string;
  executedAt: string;
  command: string;
}

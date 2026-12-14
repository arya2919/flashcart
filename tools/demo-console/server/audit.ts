import { execFile } from 'node:child_process';
import path from 'node:path';
import { promisify } from 'node:util';
import { REPO_ROOT, type ConsoleConfig } from './config.js';

const execFileAsync = promisify(execFile);

const ALLOWED_SKU_PREFIXES = new Set(['DEMO-', 'K8S-', 'BENCH-']);

export interface AuditRuleResult {
  status: 'PASS' | 'FAIL';
  rule: string;
  discrepancies: number;
}

export interface AuditRunResult {
  passed: boolean;
  exitCode: number;
  skuPrefix: string;
  executedAt: string;
  rules: AuditRuleResult[];
  rawOutput: string;
}

export function parseAuditOutput(raw: string): AuditRuleResult[] {
  const rules: AuditRuleResult[] = [];
  for (const line of raw.split('\n')) {
    const match = line.match(/^(PASS|FAIL)\s*\|\s*(.+?)\s*\|\s*discrepancies=(\d+)/);
    if (match) {
      rules.push({
        status: match[1] as 'PASS' | 'FAIL',
        rule: match[2]!.trim(),
        discrepancies: Number.parseInt(match[3]!, 10),
      });
    }
  }
  return rules;
}

export async function runConsistencyAudit(
  config: ConsoleConfig,
  skuPrefix = 'DEMO-',
): Promise<AuditRunResult> {
  if (!ALLOWED_SKU_PREFIXES.has(skuPrefix)) {
    throw new Error(`Unsupported skuPrefix '${skuPrefix}'. Allowed: DEMO-, K8S-, BENCH-.`);
  }

  const scriptPath = path.join(REPO_ROOT, 'tools/audit/run-consistency-audit.sh');
  const executedAt = new Date().toISOString();

  try {
    const { stdout, stderr } = await execFileAsync(
      scriptPath,
      ['--all', '--sku-prefix', skuPrefix],
      {
        cwd: REPO_ROOT,
        timeout: 45_000,
        env: {
          ...process.env,
          POSTGRES_HOST: config.postgresHost,
          POSTGRES_PORT: config.postgresPort,
        },
      },
    );
    const rawOutput = [stdout, stderr].filter(Boolean).join('\n').trim();
    const rules = parseAuditOutput(rawOutput);
    return {
      passed: rules.length > 0 && rules.every((r) => r.status === 'PASS'),
      exitCode: 0,
      skuPrefix,
      executedAt,
      rules,
      rawOutput,
    };
  } catch (err) {
    const execErr = err as { code?: number; stdout?: string; stderr?: string; message?: string };
    const rawOutput = [execErr.stdout, execErr.stderr, execErr.message].filter(Boolean).join('\n').trim();
    return {
      passed: false,
      exitCode: typeof execErr.code === 'number' ? execErr.code : 1,
      skuPrefix,
      executedAt,
      rules: parseAuditOutput(rawOutput),
      rawOutput,
    };
  }
}

import { z } from 'zod';
import { apiClient, type GatewayApiClient } from './client';

export const GatewaySessionSchema = z.object({
  userId: z.string().nullable(),
  authMode: z.enum(['ANONYMOUS_SIGNED_COOKIE', 'LOCAL_DEV', 'DISABLED']),
  editable: z.boolean(),
  expiresAt: z.string().nullable(),
});

export type GatewaySession = z.infer<typeof GatewaySessionSchema>;

let signedSessionMode = false;

export function setSignedSessionMode(enabled: boolean): void {
  signedSessionMode = enabled;
}

export function isSignedSessionMode(): boolean {
  return signedSessionMode;
}

export async function getGatewaySession(
  signal?: AbortSignal,
  client: GatewayApiClient = apiClient,
): Promise<GatewaySession> {
  const res = await client.request({
    method: 'GET',
    path: '/api/session',
    schema: GatewaySessionSchema,
    signal,
  });
  return res.data;
}

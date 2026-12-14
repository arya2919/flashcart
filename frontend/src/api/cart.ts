import { apiClient, type GatewayApiClient } from './client';
import { CartSchema, type CartResponse } from './schemas';

export interface AddCartItemInput {
  productId: string;
  quantity: number;
}

export async function getCart(
  signal?: AbortSignal,
  client: GatewayApiClient = apiClient,
): Promise<CartResponse> {
  const res = await client.request({
    method: 'GET',
    path: '/api/cart',
    includeUserId: true,
    schema: CartSchema,
    signal,
  });
  return res.data;
}

export async function addCartItem(
  input: AddCartItemInput,
  idempotencyKey: string,
  client: GatewayApiClient = apiClient,
): Promise<CartResponse> {
  const res = await client.request({
    method: 'POST',
    path: '/api/cart/items',
    includeUserId: true,
    idempotencyKey,
    body: input,
    schema: CartSchema,
  });
  return res.data;
}

export async function updateCartItem(
  productId: string,
  quantity: number,
  client: GatewayApiClient = apiClient,
): Promise<CartResponse> {
  const res = await client.request({
    method: 'PUT',
    path: `/api/cart/items/${encodeURIComponent(productId)}`,
    includeUserId: true,
    body: { quantity },
    schema: CartSchema,
  });
  return res.data;
}

export async function removeCartItem(
  productId: string,
  client: GatewayApiClient = apiClient,
): Promise<CartResponse> {
  const res = await client.request({
    method: 'DELETE',
    path: `/api/cart/items/${encodeURIComponent(productId)}`,
    includeUserId: true,
    schema: CartSchema,
  });
  return res.data;
}

export async function clearCart(client: GatewayApiClient = apiClient): Promise<void> {
  await client.request<void>({
    method: 'DELETE',
    path: '/api/cart',
    includeUserId: true,
  });
}

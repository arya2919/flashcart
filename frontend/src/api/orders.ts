import {
  apiClient,
  type ConditionalApiResult,
  type GatewayApiClient,
} from './client';
import {
  OrderSchema,
  OrderStatusResponseSchema,
  OrderSummarySchema,
  pagedResponseSchema,
  type OrderResponse,
  type OrderStatusResponse,
  type OrderSummaryResponse,
  type PagedResponse,
} from './schemas';

export interface CreateOrderItemInput {
  productId: string;
  quantity: number;
  expectedUnitPriceCents: number;
}

export interface CreateOrderInput {
  expectedCurrency: string;
  items: CreateOrderItemInput[];
}

export interface CreateOrderResult {
  status: number;
  replayed: boolean;
  order: OrderResponse;
  requestId: string;
}

const OrderSummaryPagedSchema = pagedResponseSchema(OrderSummarySchema);

export async function createOrder(
  input: CreateOrderInput,
  idempotencyKey: string,
  client: GatewayApiClient = apiClient,
): Promise<CreateOrderResult> {
  const res = await client.request({
    method: 'POST',
    path: '/api/orders',
    includeUserId: true,
    idempotencyKey,
    body: input,
    schema: OrderSchema,
  });
  return {
    status: res.status,
    replayed: res.status === 200,
    order: res.data,
    requestId: res.requestId,
  };
}

export async function listOrders(
  page = 0,
  size = 20,
  signal?: AbortSignal,
  client: GatewayApiClient = apiClient,
): Promise<PagedResponse<OrderSummaryResponse>> {
  const res = await client.request({
    method: 'GET',
    path: '/api/orders',
    query: { page, size },
    includeUserId: true,
    schema: OrderSummaryPagedSchema,
    signal,
  });
  return res.data;
}

export async function getOrder(
  orderId: string,
  signal?: AbortSignal,
  client: GatewayApiClient = apiClient,
): Promise<OrderResponse> {
  const res = await client.request({
    method: 'GET',
    path: `/api/orders/${encodeURIComponent(orderId)}`,
    includeUserId: true,
    schema: OrderSchema,
    signal,
  });
  return res.data;
}

export async function getOrderStatus(
  orderId: string,
  ifNoneMatch?: string,
  signal?: AbortSignal,
  client: GatewayApiClient = apiClient,
): Promise<ConditionalApiResult<OrderStatusResponse>> {
  return client.requestConditional({
    method: 'GET',
    path: `/api/orders/${encodeURIComponent(orderId)}/status`,
    includeUserId: true,
    ifNoneMatch,
    schema: OrderStatusResponseSchema,
    signal,
  });
}

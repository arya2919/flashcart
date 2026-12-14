export interface SearchQueryParams {
  q?: string;
  category?: string;
  currency?: string;
  minPrice?: number;
  maxPrice?: number;
  page?: number;
  size?: number;
  sort?: string;
}

export const queryKeys = {
  categories: () => ['categories'] as const,
  search: (params: SearchQueryParams) => ['search', params] as const,
  product: (productId: string) => ['product', productId] as const,
  cart: (userId: string) => ['cart', userId] as const,
  orders: (userId: string, page = 0, size = 20) => ['orders', userId, { page, size }] as const,
  order: (userId: string, orderId: string) => ['order', userId, orderId] as const,
  orderStatus: (userId: string, orderId: string) => ['orderStatus', userId, orderId] as const,
};

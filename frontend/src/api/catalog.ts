import { z } from 'zod';
import type { SearchQueryParams } from '../lib/queryKeys';
import { apiClient, type GatewayApiClient } from './client';
import {
  CategorySchema,
  ProductSchema,
  SearchProductItemSchema,
  pagedResponseSchema,
  type CategoryResponse,
  type PagedResponse,
  type ProductResponse,
  type SearchProductItem,
} from './schemas';

const CategoriesArraySchema = z.array(CategorySchema);
const SearchPagedSchema = pagedResponseSchema(SearchProductItemSchema);

export async function listCategories(
  signal?: AbortSignal,
  client: GatewayApiClient = apiClient,
): Promise<CategoryResponse[]> {
  const res = await client.request({
    method: 'GET',
    path: '/api/catalog/categories',
    schema: CategoriesArraySchema,
    signal,
  });
  return res.data;
}

export async function searchProducts(
  params: SearchQueryParams,
  signal?: AbortSignal,
  client: GatewayApiClient = apiClient,
): Promise<PagedResponse<SearchProductItem>> {
  const res = await client.request({
    method: 'GET',
    path: '/api/search',
    query: {
      q: params.q,
      category: params.category,
      currency: params.currency,
      minPrice: params.minPrice,
      maxPrice: params.maxPrice,
      page: params.page,
      size: params.size,
      sort: params.sort,
    },
    schema: SearchPagedSchema,
    signal,
  });
  return res.data;
}

export async function getProduct(
  productId: string,
  signal?: AbortSignal,
  client: GatewayApiClient = apiClient,
): Promise<ProductResponse> {
  const res = await client.request({
    method: 'GET',
    path: `/api/catalog/products/${encodeURIComponent(productId)}`,
    schema: ProductSchema,
    signal,
  });
  return res.data;
}

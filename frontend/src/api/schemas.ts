import { z } from 'zod';

export const CategorySchema = z.object({
  id: z.string().uuid(),
  name: z.string(),
  slug: z.string().optional(),
  parentId: z.string().uuid().nullable().optional(),
});
export type CategoryResponse = z.infer<typeof CategorySchema>;

export const ProductStatusSchema = z.enum(['ACTIVE', 'INACTIVE', 'DRAFT', 'ARCHIVED']).or(z.string());

export const ProductSchema = z.object({
  id: z.string().uuid(),
  sku: z.string(),
  name: z.string(),
  description: z.string().nullable().optional(),
  priceCents: z.number().int().nonnegative(),
  currency: z.string(),
  categoryId: z.string().uuid().nullable().optional(),
  status: ProductStatusSchema,
  version: z.number().int().optional(),
  createdAt: z.string().optional(),
  updatedAt: z.string().optional(),
});
export type ProductResponse = z.infer<typeof ProductSchema>;

export const SearchProductItemSchema = ProductSchema.extend({
  score: z.number().nullable().optional(),
  highlights: z.record(z.string(), z.array(z.string())).nullable().optional(),
});
export type SearchProductItem = z.infer<typeof SearchProductItemSchema>;

export function pagedResponseSchema<T extends z.ZodTypeAny>(itemSchema: T) {
  return z.object({
    items: z.array(itemSchema),
    page: z.number().int().nonnegative(),
    size: z.number().int().positive(),
    totalElements: z.number().int().nonnegative(),
    totalPages: z.number().int().nonnegative(),
    hasNext: z.boolean(),
    hasPrevious: z.boolean(),
  });
}

export type PagedResponse<T> = {
  items: T[];
  page: number;
  size: number;
  totalElements: number;
  totalPages: number;
  hasNext: boolean;
  hasPrevious: boolean;
};

export const CartItemSchema = z.object({
  productId: z.string().uuid(),
  sku: z.string().nullable().optional(),
  name: z.string().nullable().optional(),
  unitPriceCents: z.number().int().nonnegative().nullable(),
  currency: z.string().nullable(),
  quantity: z.number().int().positive(),
  lineTotalCents: z.number().int().nonnegative().nullable(),
  available: z.boolean(),
  stale: z.boolean().default(false),
});
export type CartItemResponse = z.infer<typeof CartItemSchema>;

export const CartSchema = z.object({
  userId: z.string(),
  items: z.array(CartItemSchema),
  itemCount: z.number().int().nonnegative(),
  totalQuantity: z.number().int().nonnegative(),
  subtotalsByCurrency: z.record(z.string(), z.number().int().nonnegative()),
  stale: z.boolean().default(false),
});
export type CartResponse = z.infer<typeof CartSchema>;

export const OrderItemSchema = z.object({
  id: z.string().uuid().optional(),
  productId: z.string().uuid(),
  sku: z.string(),
  nameSnapshot: z.string().optional(),
  name: z.string().optional(),
  unitPriceCents: z.number().int().nonnegative(),
  quantity: z.number().int().positive(),
});
export type OrderItemResponse = z.infer<typeof OrderItemSchema>;

export const OrderStatusHistorySchema = z.object({
  id: z.string().uuid().optional(),
  previousStatus: z.string().nullable().optional(),
  newStatus: z.string(),
  reason: z.string().nullable().optional(),
  createdAt: z.string(),
});

export const OrderSchema = z.object({
  id: z.string().uuid(),
  userId: z.string(),
  status: z.string(),
  totalCents: z.number().int().nonnegative(),
  currency: z.string(),
  version: z.number().int().optional(),
  createdAt: z.string(),
  updatedAt: z.string(),
  items: z.array(OrderItemSchema),
  history: z.array(OrderStatusHistorySchema).optional(),
});
export type OrderResponse = z.infer<typeof OrderSchema>;

export const OrderSummarySchema = z.object({
  id: z.string().uuid(),
  status: z.string(),
  totalCents: z.number().int().nonnegative(),
  currency: z.string(),
  createdAt: z.string(),
  updatedAt: z.string(),
});
export type OrderSummaryResponse = z.infer<typeof OrderSummarySchema>;

export const PublicOrderStatusSchema = z.enum(['Placed', 'Processing', 'Confirmed', 'Cancelled']);
export type PublicOrderStatus = z.infer<typeof PublicOrderStatusSchema>;

export const OrderStatusResponseSchema = z.object({
  orderId: z.string().uuid(),
  status: PublicOrderStatusSchema,
  message: z.string(),
  updatedAt: z.string(),
  history: z.array(
    z.object({
      status: PublicOrderStatusSchema,
      occurredAt: z.string(),
    }),
  ),
});
export type OrderStatusResponse = z.infer<typeof OrderStatusResponseSchema>;

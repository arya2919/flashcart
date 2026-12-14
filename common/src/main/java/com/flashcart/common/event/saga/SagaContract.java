package com.flashcart.common.event.saga;

public final class SagaContract {

    private SagaContract() {
    }

    public static final int SCHEMA_VERSION_V1 = 1;

    // Four Saga topics (all keyed by orderId)
    public static final String TOPIC_INVENTORY_COMMANDS_V1 = "inventory.commands.v1";
    public static final String TOPIC_INVENTORY_EVENTS_V1 = "inventory.events.v1";
    public static final String TOPIC_PAYMENT_COMMANDS_V1 = "payment.commands.v1";
    public static final String TOPIC_PAYMENT_EVENTS_V1 = "payment.events.v1";

    // Dead-letter topics for poison commands
    public static final String TOPIC_INVENTORY_COMMANDS_DLT = "inventory.commands.v1.DLT";
    public static final String TOPIC_PAYMENT_COMMANDS_DLT = "payment.commands.v1.DLT";

    // Commands
    public static final String CMD_RESERVE_INVENTORY = "ReserveInventory";
    public static final String CMD_CONFIRM_INVENTORY = "ConfirmInventory";
    public static final String CMD_RELEASE_INVENTORY = "ReleaseInventory";
    public static final String CMD_CHARGE_PAYMENT = "ChargePayment";
    public static final String CMD_REFUND_PAYMENT = "RefundPayment";

    // Inventory replies & events
    public static final String EVT_INVENTORY_RESERVED = "InventoryReserved";
    public static final String EVT_INVENTORY_RESERVATION_FAILED = "InventoryReservationFailed";
    public static final String EVT_INVENTORY_CONFIRMED = "InventoryConfirmed";
    public static final String EVT_INVENTORY_CONFIRM_FAILED = "InventoryConfirmFailed";
    public static final String EVT_INVENTORY_RELEASED = "InventoryReleased";
    public static final String EVT_INVENTORY_RELEASE_FAILED = "InventoryReleaseFailed";
    public static final String EVT_INVENTORY_RESERVATION_EXPIRED = "InventoryReservationExpired";

    // Payment replies & events
    public static final String EVT_PAYMENT_CAPTURED = "PaymentCaptured";
    public static final String EVT_PAYMENT_DECLINED = "PaymentDeclined";
    public static final String EVT_PAYMENT_REFUNDED = "PaymentRefunded";
    public static final String EVT_PAYMENT_REFUND_FAILED = "PaymentRefundFailed";
}

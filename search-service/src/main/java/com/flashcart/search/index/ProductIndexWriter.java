package com.flashcart.search.index;

public interface ProductIndexWriter {

    WriteOutcome indexProduct(ProductDocument document, long externalVersion);
}

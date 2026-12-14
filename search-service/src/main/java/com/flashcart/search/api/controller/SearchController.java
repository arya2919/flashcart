package com.flashcart.search.api.controller;

import com.flashcart.search.api.dto.PagedResponse;
import com.flashcart.search.api.dto.SearchProductItem;
import com.flashcart.search.service.ProductSearchService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/search")
public class SearchController {

    private final ProductSearchService searchService;

    public SearchController(ProductSearchService searchService) {
        this.searchService = searchService;
    }

    @GetMapping
    public ResponseEntity<PagedResponse<SearchProductItem>> search(
            @RequestParam(name = "q", required = false) String q,
            @RequestParam(name = "category", required = false) UUID category,
            @RequestParam(name = "currency", required = false) String currency,
            @RequestParam(name = "minPrice", required = false) Long minPrice,
            @RequestParam(name = "maxPrice", required = false) Long maxPrice,
            @RequestParam(name = "page", required = false) Integer page,
            @RequestParam(name = "size", required = false) Integer size,
            @RequestParam(name = "sort", required = false) String sort
    ) {
        return ResponseEntity.ok(
                searchService.search(q, category, currency, minPrice, maxPrice, page, size, sort)
        );
    }
}

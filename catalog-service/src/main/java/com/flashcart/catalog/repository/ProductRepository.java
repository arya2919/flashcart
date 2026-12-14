package com.flashcart.catalog.repository;

import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.domain.ProductStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ProductRepository extends JpaRepository<ProductEntity, UUID> {

    Optional<ProductEntity> findByIdAndStatus(UUID id, ProductStatus status);

    Page<ProductEntity> findByStatus(ProductStatus status, Pageable pageable);

    Page<ProductEntity> findByStatusAndCategoryId(ProductStatus status, UUID categoryId, Pageable pageable);

    List<ProductEntity> findAllByOrderByIdAsc(Pageable pageable);

    List<ProductEntity> findByIdGreaterThanOrderByIdAsc(UUID afterId, Pageable pageable);

    long countByStatus(ProductStatus status);
}

package com.fastorder.menu.domain.repository;

import com.fastorder.menu.domain.model.MenuItem;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface MenuItemRepository extends JpaRepository<MenuItem, UUID> {

    @Query("SELECT m FROM MenuItem m JOIN FETCH m.category c WHERE m.active = true ORDER BY c.sortOrder, m.name")
    List<MenuItem> findAllActiveWithCategory();

    @Query("SELECT m FROM MenuItem m JOIN FETCH m.category WHERE m.category.id = :categoryId AND m.active = true")
    List<MenuItem> findActiveByCategoryId(@Param("categoryId") UUID categoryId);

    boolean existsByNameIgnoreCaseAndCategoryId(String name, UUID categoryId);
}

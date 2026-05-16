package com.fastorder.menu.application.service;

import com.fastorder.menu.application.dto.request.CreateMenuItemRequest;
import com.fastorder.menu.application.dto.response.MenuItemResponse;
import com.fastorder.menu.domain.model.Category;
import com.fastorder.menu.domain.model.MenuItem;
import com.fastorder.menu.domain.repository.CategoryRepository;
import com.fastorder.menu.domain.repository.MenuItemRepository;
import jakarta.persistence.EntityNotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional(readOnly = true)
public class MenuItemService {

    private final MenuItemRepository menuItemRepository;
    private final CategoryRepository categoryRepository;

    /**
     * Resultado cacheado en Redis por 5 minutos.
     * Cache key: "menu::all-active"
     */
    @Cacheable(value = "menu", key = "'all-active'")
    public List<MenuItemResponse> findAllActive() {
        log.debug("Cache MISS — cargando menú desde base de datos");
        return menuItemRepository.findAllActiveWithCategory().stream()
                .map(this::toResponse)
                .toList();
    }

    @Cacheable(value = "menu", key = "'category-' + #categoryId")
    public List<MenuItemResponse> findByCategory(UUID categoryId) {
        return menuItemRepository.findActiveByCategoryId(categoryId).stream()
                .map(this::toResponse)
                .toList();
    }

    public MenuItemResponse findById(UUID id) {
        return menuItemRepository.findById(id)
                .map(this::toResponse)
                .orElseThrow(() -> new EntityNotFoundException("Plato no encontrado: " + id));
    }

    /**
     * Invalida el cache del menú completo al crear un nuevo plato.
     */
    @Transactional
    @CacheEvict(value = "menu", allEntries = true)
    public MenuItemResponse create(CreateMenuItemRequest request) {
        Category category = categoryRepository.findById(request.getCategoryId())
                .orElseThrow(() -> new EntityNotFoundException("Categoría no encontrada: " + request.getCategoryId()));

        if (menuItemRepository.existsByNameIgnoreCaseAndCategoryId(request.getName(), request.getCategoryId())) {
            throw new IllegalArgumentException("Ya existe un plato con ese nombre en la categoría");
        }

        MenuItem item = MenuItem.builder()
                .category(category)
                .name(request.getName())
                .description(request.getDescription())
                .price(request.getPrice())
                .imageUrl(request.getImageUrl())
                .prepTimeMin(request.getPrepTimeMin() != null ? request.getPrepTimeMin() : 15)
                .build();

        MenuItem saved = menuItemRepository.save(item);
        log.info("Plato creado: id={}, name={}, price={}", saved.getId(), saved.getName(), saved.getPrice());
        return toResponse(saved);
    }

    @Transactional
    @CacheEvict(value = "menu", allEntries = true)
    public void deactivate(UUID id) {
        MenuItem item = menuItemRepository.findById(id)
                .orElseThrow(() -> new EntityNotFoundException("Plato no encontrado: " + id));
        item.setActive(false);
        menuItemRepository.save(item);
        log.info("Plato desactivado: id={}", id);
    }

    private MenuItemResponse toResponse(MenuItem m) {
        return MenuItemResponse.builder()
                .id(m.getId())
                .categoryId(m.getCategory().getId())
                .categoryName(m.getCategory().getName())
                .name(m.getName())
                .description(m.getDescription())
                .price(m.getPrice())
                .currency(m.getCurrency())
                .imageUrl(m.getImageUrl())
                .prepTimeMin(m.getPrepTimeMin())
                .active(m.getActive())
                .createdAt(m.getCreatedAt())
                .updatedAt(m.getUpdatedAt())
                .build();
    }
}

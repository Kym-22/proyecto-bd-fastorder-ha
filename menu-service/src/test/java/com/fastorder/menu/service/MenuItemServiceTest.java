package com.fastorder.menu.service;

import com.fastorder.menu.application.dto.request.CreateMenuItemRequest;
import com.fastorder.menu.application.dto.response.MenuItemResponse;
import com.fastorder.menu.application.service.MenuItemService;
import com.fastorder.menu.domain.model.Category;
import com.fastorder.menu.domain.model.MenuItem;
import com.fastorder.menu.domain.repository.CategoryRepository;
import com.fastorder.menu.domain.repository.MenuItemRepository;
import jakarta.persistence.EntityNotFoundException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("MenuItemService — Unit Tests")
class MenuItemServiceTest {

    @Mock private MenuItemRepository menuItemRepository;
    @Mock private CategoryRepository categoryRepository;
    @InjectMocks private MenuItemService menuItemService;

    private Category category;
    private MenuItem menuItem;

    @BeforeEach
    void setUp() {
        category = Category.builder()
                .id(UUID.randomUUID())
                .name("Entradas")
                .active(true)
                .sortOrder(0)
                .createdAt(OffsetDateTime.now())
                .build();

        menuItem = MenuItem.builder()
                .id(UUID.randomUUID())
                .category(category)
                .name("Ceviche")
                .description("Fresco y picante")
                .price(new BigDecimal("65.00"))
                .currency("GTQ")
                .prepTimeMin(10)
                .active(true)
                .createdAt(OffsetDateTime.now())
                .updatedAt(OffsetDateTime.now())
                .build();
    }

    @Test
    @DisplayName("findAllActive devuelve lista mapeada")
    void findAllActive_devuelveLista() {
        when(menuItemRepository.findAllActiveWithCategory()).thenReturn(List.of(menuItem));

        List<MenuItemResponse> result = menuItemService.findAllActive();

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getName()).isEqualTo("Ceviche");
        assertThat(result.get(0).getCategoryName()).isEqualTo("Entradas");
    }

    @Test
    @DisplayName("findAllActive sin platos devuelve lista vacía")
    void findAllActive_listaVacia() {
        when(menuItemRepository.findAllActiveWithCategory()).thenReturn(List.of());

        assertThat(menuItemService.findAllActive()).isEmpty();
    }

    @Test
    @DisplayName("findByCategory devuelve platos de la categoría")
    void findByCategory_devuelveResultados() {
        when(menuItemRepository.findActiveByCategoryId(category.getId()))
                .thenReturn(List.of(menuItem));

        List<MenuItemResponse> result = menuItemService.findByCategory(category.getId());

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getCategoryId()).isEqualTo(category.getId());
    }

    @Test
    @DisplayName("findById existente devuelve respuesta mapeada")
    void findById_encontrado() {
        when(menuItemRepository.findById(menuItem.getId())).thenReturn(Optional.of(menuItem));

        MenuItemResponse result = menuItemService.findById(menuItem.getId());

        assertThat(result.getId()).isEqualTo(menuItem.getId());
        assertThat(result.getPrice()).isEqualByComparingTo("65.00");
    }

    @Test
    @DisplayName("findById inexistente lanza EntityNotFoundException")
    void findById_noEncontrado() {
        UUID id = UUID.randomUUID();
        when(menuItemRepository.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> menuItemService.findById(id))
                .isInstanceOf(EntityNotFoundException.class)
                .hasMessageContaining(id.toString());
    }

    @Test
    @DisplayName("create con categoría inexistente lanza EntityNotFoundException")
    void create_categoriaNoExiste() {
        CreateMenuItemRequest request = buildRequest("Sopa", new BigDecimal("45.00"), UUID.randomUUID());
        when(categoryRepository.findById(request.getCategoryId())).thenReturn(Optional.empty());

        assertThatThrownBy(() -> menuItemService.create(request))
                .isInstanceOf(EntityNotFoundException.class);

        verify(menuItemRepository, never()).save(any());
    }

    @Test
    @DisplayName("create con nombre duplicado en la categoría lanza IllegalArgumentException")
    void create_nombreDuplicadoEnCategoria() {
        CreateMenuItemRequest request = buildRequest("Ceviche", new BigDecimal("65.00"), category.getId());
        when(categoryRepository.findById(category.getId())).thenReturn(Optional.of(category));
        when(menuItemRepository.existsByNameIgnoreCaseAndCategoryId("Ceviche", category.getId()))
                .thenReturn(true);

        assertThatThrownBy(() -> menuItemService.create(request))
                .isInstanceOf(IllegalArgumentException.class);

        verify(menuItemRepository, never()).save(any());
    }

    @Test
    @DisplayName("create happy path guarda y devuelve el plato")
    void create_nuevo() {
        CreateMenuItemRequest request = buildRequest("Tacos", new BigDecimal("50.00"), category.getId());
        when(categoryRepository.findById(category.getId())).thenReturn(Optional.of(category));
        when(menuItemRepository.existsByNameIgnoreCaseAndCategoryId(any(), any())).thenReturn(false);
        when(menuItemRepository.save(any(MenuItem.class))).thenAnswer(inv -> {
            MenuItem item = inv.getArgument(0);
            return MenuItem.builder()
                    .id(UUID.randomUUID())
                    .category(category)
                    .name(item.getName())
                    .price(item.getPrice())
                    .prepTimeMin(item.getPrepTimeMin())
                    .currency("GTQ")
                    .active(true)
                    .createdAt(OffsetDateTime.now())
                    .updatedAt(OffsetDateTime.now())
                    .build();
        });

        MenuItemResponse result = menuItemService.create(request);

        assertThat(result.getName()).isEqualTo("Tacos");
        assertThat(result.getPrice()).isEqualByComparingTo("50.00");
    }

    @Test
    @DisplayName("create sin prepTimeMin usa default 15 minutos")
    void create_prepTimeMinDefault() {
        CreateMenuItemRequest request = buildRequest("Tostadas", new BigDecimal("30.00"), category.getId());
        request.setPrepTimeMin(null);

        when(categoryRepository.findById(any())).thenReturn(Optional.of(category));
        when(menuItemRepository.existsByNameIgnoreCaseAndCategoryId(any(), any())).thenReturn(false);
        when(menuItemRepository.save(any(MenuItem.class))).thenAnswer(inv -> {
            MenuItem item = inv.getArgument(0);
            return MenuItem.builder()
                    .id(UUID.randomUUID())
                    .category(category)
                    .name(item.getName())
                    .price(item.getPrice())
                    .prepTimeMin(item.getPrepTimeMin())
                    .currency("GTQ")
                    .active(true)
                    .createdAt(OffsetDateTime.now())
                    .updatedAt(OffsetDateTime.now())
                    .build();
        });

        MenuItemResponse result = menuItemService.create(request);

        assertThat(result.getPrepTimeMin()).isEqualTo(15);
    }

    @Test
    @DisplayName("deactivate con id inexistente lanza EntityNotFoundException")
    void deactivate_noEncontrado() {
        UUID id = UUID.randomUUID();
        when(menuItemRepository.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> menuItemService.deactivate(id))
                .isInstanceOf(EntityNotFoundException.class);
    }

    @Test
    @DisplayName("deactivate pone active=false y guarda")
    void deactivate_desactiva() {
        when(menuItemRepository.findById(menuItem.getId())).thenReturn(Optional.of(menuItem));
        when(menuItemRepository.save(any())).thenReturn(menuItem);

        menuItemService.deactivate(menuItem.getId());

        assertThat(menuItem.getActive()).isFalse();
        verify(menuItemRepository).save(menuItem);
    }

    private CreateMenuItemRequest buildRequest(String name, BigDecimal price, UUID categoryId) {
        CreateMenuItemRequest req = new CreateMenuItemRequest();
        req.setName(name);
        req.setPrice(price);
        req.setCategoryId(categoryId);
        req.setPrepTimeMin(15);
        return req;
    }
}

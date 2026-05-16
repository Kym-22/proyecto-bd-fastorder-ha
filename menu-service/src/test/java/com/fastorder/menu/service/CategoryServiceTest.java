package com.fastorder.menu.service;

import com.fastorder.menu.application.dto.request.CreateCategoryRequest;
import com.fastorder.menu.application.dto.response.CategoryResponse;
import com.fastorder.menu.application.service.CategoryService;
import com.fastorder.menu.domain.model.Category;
import com.fastorder.menu.domain.repository.CategoryRepository;
import jakarta.persistence.EntityNotFoundException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("CategoryService — Unit Tests")
class CategoryServiceTest {

    @Mock private CategoryRepository categoryRepository;
    @InjectMocks private CategoryService categoryService;

    private Category category;

    @BeforeEach
    void setUp() {
        category = Category.builder()
                .id(UUID.randomUUID())
                .name("Entradas")
                .description("Platos de entrada")
                .sortOrder(1)
                .active(true)
                .createdAt(OffsetDateTime.now())
                .build();
    }

    @Test
    @DisplayName("findAllActive devuelve lista mapeada de categorías activas")
    void findAllActive_devuelveLista() {
        when(categoryRepository.findByActiveTrueOrderBySortOrderAsc())
                .thenReturn(List.of(category));

        List<CategoryResponse> result = categoryService.findAllActive();

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getName()).isEqualTo("Entradas");
        assertThat(result.get(0).getActive()).isTrue();
    }

    @Test
    @DisplayName("findAllActive con repositorio vacío devuelve lista vacía")
    void findAllActive_listaVacia() {
        when(categoryRepository.findByActiveTrueOrderBySortOrderAsc()).thenReturn(List.of());

        assertThat(categoryService.findAllActive()).isEmpty();
    }

    @Test
    @DisplayName("findById existente devuelve respuesta mapeada")
    void findById_encontrada() {
        when(categoryRepository.findById(category.getId())).thenReturn(Optional.of(category));

        CategoryResponse result = categoryService.findById(category.getId());

        assertThat(result.getId()).isEqualTo(category.getId());
        assertThat(result.getName()).isEqualTo("Entradas");
    }

    @Test
    @DisplayName("findById inexistente lanza EntityNotFoundException")
    void findById_noEncontrada() {
        UUID id = UUID.randomUUID();
        when(categoryRepository.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> categoryService.findById(id))
                .isInstanceOf(EntityNotFoundException.class)
                .hasMessageContaining(id.toString());
    }

    @Test
    @DisplayName("create con nombre duplicado lanza IllegalArgumentException")
    void create_nombreDuplicado() {
        CreateCategoryRequest request = new CreateCategoryRequest();
        request.setName("Entradas");

        when(categoryRepository.existsByNameIgnoreCase("Entradas")).thenReturn(true);

        assertThatThrownBy(() -> categoryService.create(request))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Entradas");

        verify(categoryRepository, never()).save(any());
    }

    @Test
    @DisplayName("create happy path guarda y devuelve la categoría")
    void create_nuevo() {
        CreateCategoryRequest request = new CreateCategoryRequest();
        request.setName("Postres");
        request.setDescription("Dulces");
        request.setSortOrder(2);

        when(categoryRepository.existsByNameIgnoreCase("Postres")).thenReturn(false);
        when(categoryRepository.save(any(Category.class))).thenAnswer(inv -> {
            Category c = inv.getArgument(0);
            c = Category.builder()
                    .id(UUID.randomUUID())
                    .name(c.getName())
                    .description(c.getDescription())
                    .sortOrder(c.getSortOrder())
                    .active(true)
                    .createdAt(OffsetDateTime.now())
                    .build();
            return c;
        });

        CategoryResponse result = categoryService.create(request);

        assertThat(result.getName()).isEqualTo("Postres");
        assertThat(result.getSortOrder()).isEqualTo(2);
    }

    @Test
    @DisplayName("create sin sortOrder usa 0 como default")
    void create_sortOrderDefault() {
        CreateCategoryRequest request = new CreateCategoryRequest();
        request.setName("Bebidas");
        request.setSortOrder(null);

        when(categoryRepository.existsByNameIgnoreCase(any())).thenReturn(false);
        when(categoryRepository.save(any(Category.class))).thenAnswer(inv -> {
            Category c = inv.getArgument(0);
            return Category.builder()
                    .id(UUID.randomUUID())
                    .name(c.getName())
                    .sortOrder(c.getSortOrder())
                    .active(true)
                    .createdAt(OffsetDateTime.now())
                    .build();
        });

        CategoryResponse result = categoryService.create(request);

        assertThat(result.getSortOrder()).isEqualTo(0);
    }

    @Test
    @DisplayName("deactivate con id inexistente lanza EntityNotFoundException")
    void deactivate_noEncontrada() {
        UUID id = UUID.randomUUID();
        when(categoryRepository.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> categoryService.deactivate(id))
                .isInstanceOf(EntityNotFoundException.class);
    }

    @Test
    @DisplayName("deactivate pone active=false y guarda")
    void deactivate_desactiva() {
        when(categoryRepository.findById(category.getId())).thenReturn(Optional.of(category));
        when(categoryRepository.save(any())).thenReturn(category);

        categoryService.deactivate(category.getId());

        assertThat(category.getActive()).isFalse();
        verify(categoryRepository).save(category);
    }
}

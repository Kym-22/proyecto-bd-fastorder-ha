package com.fastorder.inventory.domain.repository;

import com.fastorder.inventory.domain.model.StockReservation;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface StockReservationRepository extends JpaRepository<StockReservation, UUID> {

    Optional<StockReservation> findByOrderIdAndMenuItemId(UUID orderId, UUID menuItemId);

    List<StockReservation> findByOrderId(UUID orderId);

    boolean existsByOrderIdAndMenuItemId(UUID orderId, UUID menuItemId);
}

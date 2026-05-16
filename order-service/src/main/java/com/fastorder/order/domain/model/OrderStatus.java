package com.fastorder.order.domain.model;

import java.util.EnumSet;
import java.util.Set;

/**
 * Estados del pedido con transiciones válidas.
 * Cada estado conoce a qué estados puede avanzar, lo que permite validar
 * en tiempo de ejecución que no ocurran transiciones ilegales.
 */
public enum OrderStatus {

    PENDING {
        @Override public Set<OrderStatus> validNextStates() {
            return EnumSet.of(CONFIRMED, CANCELLED);
        }
    },
    CONFIRMED {
        @Override public Set<OrderStatus> validNextStates() {
            return EnumSet.of(IN_PREPARATION, CANCELLING);
        }
    },
    IN_PREPARATION {
        @Override public Set<OrderStatus> validNextStates() {
            return EnumSet.of(READY, CANCELLING);
        }
    },
    READY {
        @Override public Set<OrderStatus> validNextStates() {
            return EnumSet.of(DELIVERED);
        }
    },
    DELIVERED {
        @Override public Set<OrderStatus> validNextStates() {
            return EnumSet.noneOf(OrderStatus.class);
        }
    },
    CANCELLING {
        @Override public Set<OrderStatus> validNextStates() {
            return EnumSet.of(CANCELLED);
        }
    },
    CANCELLED {
        @Override public Set<OrderStatus> validNextStates() {
            return EnumSet.noneOf(OrderStatus.class);
        }
    };

    public abstract Set<OrderStatus> validNextStates();

    public boolean canTransitionTo(OrderStatus next) {
        return validNextStates().contains(next);
    }
}

package com.fastorder.kitchen.domain.model;

import java.util.EnumSet;
import java.util.Set;

/**
 * Estados del ticket de cocina con transiciones válidas.
 *
 * <pre>
 *   IN_QUEUE → IN_PROGRESS | REJECTED
 *   IN_PROGRESS → COMPLETED | REJECTED
 *   COMPLETED  → (terminal)
 *   REJECTED   → (terminal)
 * </pre>
 *
 * El scheduler de progresión usa estas transiciones para avanzar automáticamente
 * los tickets. La API REST permite al staff de cocina rechazar tickets en
 * cualquier estado no terminal.
 */
public enum TicketStatus {

    IN_QUEUE {
        @Override public Set<TicketStatus> validNextStates() {
            return EnumSet.of(IN_PROGRESS, REJECTED);
        }
    },
    IN_PROGRESS {
        @Override public Set<TicketStatus> validNextStates() {
            return EnumSet.of(COMPLETED, REJECTED);
        }
    },
    COMPLETED {
        @Override public Set<TicketStatus> validNextStates() {
            return EnumSet.noneOf(TicketStatus.class);
        }
    },
    REJECTED {
        @Override public Set<TicketStatus> validNextStates() {
            return EnumSet.noneOf(TicketStatus.class);
        }
    };

    public abstract Set<TicketStatus> validNextStates();

    public boolean canTransitionTo(TicketStatus next) {
        return validNextStates().contains(next);
    }

    public boolean isTerminal() {
        return validNextStates().isEmpty();
    }
}

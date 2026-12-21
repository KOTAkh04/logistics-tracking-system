package com.logistics.repository;

import com.logistics.model.Shipment;
import com.logistics.model.ShipmentSnapshot;
import com.logistics.model.ShipmentStatus;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Keeps shipments in a {@link ConcurrentHashMap}: a HashMap that many threads can use safely at
 * once without one big lock (it locks only the bucket being written).
 */
public final class InMemoryShipmentRepository implements ShipmentRepository {

    private final Map<String, Shipment> shipments = new ConcurrentHashMap<>();

    @Override
    public Optional<Shipment> findById(String id) {
        return Optional.ofNullable(shipments.get(id));
    }

    @Override
    public boolean saveIfAbsent(Shipment shipment) {
        return shipments.putIfAbsent(shipment.id(), shipment) == null;   // atomic
    }

    @Override
    public int count() {
        return shipments.size();
    }

    @Override
    public List<ShipmentSnapshot> snapshots() {
        return shipments.values().stream()
                .map(Shipment::snapshot)
                .sorted(Comparator.comparing(ShipmentSnapshot::id))
                .toList();
    }

    @Override
    public List<ShipmentSnapshot> snapshotsByStatus(ShipmentStatus status) {
        return shipments.values().stream()
                .map(Shipment::snapshot)
                .filter(s -> s.status() == status)
                .sorted(Comparator.comparing(ShipmentSnapshot::id))
                .toList();
    }
}

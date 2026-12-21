package com.logistics.repository;

import com.logistics.model.Shipment;
import com.logistics.model.ShipmentSnapshot;
import com.logistics.model.ShipmentStatus;

import java.util.List;
import java.util.Optional;

/**
 * Where shipments are stored. The rest of the system only knows this interface, so the
 * in-memory implementation could be swapped for a JDBC/JPA one without touching the services.
 */
public interface ShipmentRepository {

    Optional<Shipment> findById(String id);

    /** Store the shipment only if the id is free. Returns false if it already exists. */
    boolean saveIfAbsent(Shipment shipment);

    int count();

    /** Immutable copies of all shipments, sorted by id. */
    List<ShipmentSnapshot> snapshots();

    /** Immutable copies of the shipments currently in the given status, sorted by id. */
    List<ShipmentSnapshot> snapshotsByStatus(ShipmentStatus status);
}

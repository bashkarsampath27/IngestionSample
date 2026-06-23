package com.raven.ingestion;

import jakarta.persistence.*;
import lombok.Getter;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/** DOMAIN destination row. Deterministic id so em.merge() behaves as ON CONFLICT DO UPDATE. Adapt to your output. */
@Getter
@Entity
@Table(name = "geocoded_address")
public class GeocodedAddress {

    @Id
    private UUID id;

    private String addressLine;
    private String city;
    private String province;
    private String postalCode;
    private Double latitude;
    private Double longitude;

    protected GeocodedAddress() {}

    public static GeocodedAddress of(String addressLine, String city, String province, String postalCode) {
        var a = new GeocodedAddress();
        a.id = UUID.nameUUIDFromBytes((addressLine + "|" + postalCode).getBytes(StandardCharsets.UTF_8));
        a.addressLine = addressLine;
        a.city = city;
        a.province = province;
        a.postalCode = postalCode;
        return a;
    }

    public void locate(double lat, double lon) {
        this.latitude = lat;
        this.longitude = lon;
    }
}

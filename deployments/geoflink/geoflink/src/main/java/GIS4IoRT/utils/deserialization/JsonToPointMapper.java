package GIS4IoRT.utils.deserialization;

import GeoFlink.spatialIndices.UniformGrid;
import GeoFlink.spatialObjects.Point;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

public class JsonToPointMapper implements MapFunction<String, Point> {

    private final UniformGrid uGrid;
    private final String idPath;
    private final String t0Path;
    private final String t1Path;
    private final String latPath;
    private final String lonPath;

    private transient ObjectMapper objectMapper;

    public JsonToPointMapper(UniformGrid uGrid,
                             String idPath,
                             String t0Path,
                             String t1Path,
                             String latPath,
                             String lonPath) {
        this.uGrid = uGrid;
        this.idPath = idPath;
        this.t0Path = t0Path;
        this.t1Path = t1Path;
        this.latPath = latPath;
        this.lonPath = lonPath;
    }

    @Override
    public Point map(String jsonString) {
        return parsePoint(null, jsonString, false);
    }

    public Point map(String key, String value) {
        return parsePoint(key, value, true);
    }

    private Point parsePoint(String idOverride, String jsonString, boolean useKeyAsId) {
        try {
            if (objectMapper == null) {
                objectMapper = new ObjectMapper();
            }

            JsonNode root = objectMapper.readTree(jsonString);

            String id = idOverride;
            if (!useKeyAsId) {
                JsonNode idNode = root.at(idPath);
                if (idNode.isMissingNode()) {
                    System.err.println("MISSING ID at '" + idPath + "' in: " + jsonString);
                    return null;
                }
                id = idNode.asText();
            }

            JsonNode latNode = root.at(latPath);
            JsonNode lonNode = root.at(lonPath);
            JsonNode t0Node = root.at(t0Path);
            JsonNode t1Node = root.at(t1Path);

            if (latNode.isMissingNode() || lonNode.isMissingNode()) {
                System.err.println("MISSING COORDS in: " + jsonString);
                return null;
            }

            double lat = latNode.asDouble();
            double lon = lonNode.asDouble();

            if (t0Node.isMissingNode() || t1Node.isMissingNode()) {
                System.err.println("MISSING TIMESTAMPS in: " + jsonString);
                return new Point(id, lon, lat, 0, 0, uGrid);
            }

            long t0Nanos = t0Node.asLong();
            long t1Nanos = t1Node.asLong();

            return new Point(id, lon, lat, t0Nanos, t1Nanos, uGrid);

        } catch (Exception e) {
            System.err.println("JSON PARSE ERROR: " + jsonString);
            e.printStackTrace();
            return null;
        }
    }
}
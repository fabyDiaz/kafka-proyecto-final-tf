package cl.telentofuturo.Kafka_consumer;

import org.springframework.http.HttpEntity;
import org.springframework.http.*;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

@Service
public class SensorDataForwarder {

    private final RestTemplate restTemplate = new RestTemplate();

    // Esta es tu api_key_company que siempre va en el header
    //private static final String API_KEY="b673b0007b9e4d8295f81b8c51bf02d0";
    private static final String API_KEY="4fe8f85aff0a4fcc8cac0c950feffe5e";


    private static final String API_URL = "http://localhost:8080/api/v1/sensor_data";

    public void enviarDatosAlBackend(String mensajeKafka) {
        try {
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);

            HttpEntity<String> request = new HttpEntity<>(mensajeKafka, headers);

            ResponseEntity<String> response = restTemplate.postForEntity(API_URL, request, String.class);

            System.out.println("Respuesta del servidor: " + response.getStatusCode());

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}

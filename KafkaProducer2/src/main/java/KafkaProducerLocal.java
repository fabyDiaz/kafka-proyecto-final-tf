import org.apache.kafka.clients.producer.*;
import org.json.JSONArray;
import org.json.JSONObject;

import java.time.Instant;
import java.util.*;

public class KafkaProducerLocal {
    private static final String API_KEY = "b673b0007b9e4d8295f81b8c51bf02d0";
    //private static final String API_KEY ="4fe8f85aff0a4fcc8cac0c950feffe5e";
    private static final Random random = new Random();
    private static KafkaProducer<String, String> producer;
    private static String topicName;

    public static void main(String[] args) {
        topicName = "Paralelo_01_Grupo_01"; // Nombre del canal

        // Configuración del productor para Kafka
        Properties properties = new Properties();
        properties.put("bootstrap.servers", "lw01.ddns.net:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        producer = new KafkaProducer<>(properties);
        Scanner scanner = new Scanner(System.in);

        System.out.println("Conectado al canal: " + topicName);
        System.out.println("Enviando datos de simulación cada 30 segundos...");
        System.out.println("Presiona Enter para finalizar en cualquier momento.");

        // Configuramos el timer para enviar datos cada 30 segundos
        Timer timer = new Timer();
        timer.schedule(new TimerTask() {
            @Override
            public void run() {
                sendSimulationData();
            }
        }, 0, 30000); // 0 ms delay inicial, 30000 ms (30 segundos) entre ejecuciones

        // Esperar a que el usuario presione Enter para finalizar
        scanner.nextLine();

        // Limpiar recursos
        timer.cancel();
        producer.close();
        scanner.close();
        System.out.println("Programa finalizado.");
    }

    private static void sendSimulationData() {
        try {
            // Crear los datos JSON
            JSONObject rootObject = new JSONObject();
            rootObject.put("api_key", API_KEY);

            JSONArray dataArray = new JSONArray();

            // Generamos entre 2 y 5 muestras de datos
            int numSamples = 2 + random.nextInt(4);
            for (int i = 0; i < numSamples; i++) {
                JSONObject dataPoint = new JSONObject();

                // Timestamp actual con variación de algunos segundos/minutos
                long timestamp = Instant.now().getEpochSecond() - (i * random.nextInt(1000));
                dataPoint.put("timestamp", timestamp);

                // Temperatura entre 18 y 32 grados
                double temperature = 18 + (random.nextDouble() * 14);
                dataPoint.put("temp", Math.round(temperature * 10.0) / 10.0);

                // Humedad entre 0.3 y 0.9
                double humidity = 0.3 + (random.nextDouble() * 0.6);
                dataPoint.put("humidity", Math.round(humidity * 10.0) / 10.0);

                dataArray.put(dataPoint);
            }

            rootObject.put("json_data", dataArray);

            // Convertir el JSON a string
            String jsonMessage = rootObject.toString();

            // Enviar el mensaje a Kafka
            ProducerRecord<String, String> record = new ProducerRecord<>(topicName, jsonMessage);
            producer.send(record);

            System.out.println("Mensaje enviado: " + jsonMessage);

        } catch (Exception e) {
            System.err.println("Error al enviar datos: " + e.getMessage());
            e.printStackTrace();
        }
    }
}

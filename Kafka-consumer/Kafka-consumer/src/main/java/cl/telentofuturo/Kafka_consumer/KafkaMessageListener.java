package cl.telentofuturo.Kafka_consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class KafkaMessageListener {
    private final SensorDataForwarder forwarder;

    public KafkaMessageListener(SensorDataForwarder forwarder) {
        this.forwarder = forwarder;
    }

    @KafkaListener(topics = "Paralelo_01_Grupo_01", groupId = "grupo_iot")
    public void escuchar(String mensajeKafka) {
        System.out.println("🔥 Mensaje recibido desde Kafka: " + mensajeKafka);
        forwarder.enviarDatosAlBackend(mensajeKafka);
    }
}

package com.willca.payment.repository;

import com.willca.payment.model.ProcessedMessage;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface ProcessedMessageRepository extends MongoRepository<ProcessedMessage, String> {
}

package com.innowise.paymentservice.mapper;


import com.innowise.paymentservice.dto.PaymentRequestDTO;
import com.innowise.paymentservice.dto.PaymentResponseDTO;
import com.innowise.paymentservice.entity.PaymentEntity;
import org.mapstruct.Mapper;

@Mapper(componentModel = "spring")
public interface PaymentMapper {

    PaymentEntity toEntity(PaymentRequestDTO dto);

    PaymentResponseDTO toDto(PaymentEntity entity);
}

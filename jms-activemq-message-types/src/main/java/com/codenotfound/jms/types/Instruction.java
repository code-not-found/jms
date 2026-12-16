package com.codenotfound.jms.types;

import java.io.Serializable;

/**
 * An instruction for a warehouse: what to do with how much of which product.
 */
public record Instruction(int instructionType, int productCode, int quantity, int unitOfMeasure,
    long timestamp) implements Serializable {
}

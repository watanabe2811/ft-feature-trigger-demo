from feast import Entity, ValueType

debit_customer = Entity(
    name="debit_customer",
    join_keys=["debit_customer"],
    value_type=ValueType.STRING,
    description="Sender / debit-side customer ID — primary feature entity",
)

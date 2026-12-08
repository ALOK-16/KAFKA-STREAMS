package com.lab;

public class OrderSummary
{
    private Long count;
    private Long total;


    public OrderSummary()
    {

    }

    public OrderSummary(Long count, Long total)
    {

        this.count = count;
        this.total = total;
    }


    public Long getCount()
    {
        return count;
    }

    public void setCount(Long count) {
        this.count = count;
    }

    public Long getTotal() {
        return total;
    }

    public void setTotal(Long total) {
        this.total = total;
    }
}

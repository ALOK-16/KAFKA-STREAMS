package com.lab;

public class TotalCountAndHighest
{
    private Long count;
    private Long highest;

    public TotalCountAndHighest()
    {

    }
    public TotalCountAndHighest(Long count, Long highest)
    {
        this.count = count;
        this.highest = highest;
    }

    public Long getCount() {
        return count;
    }

    public void setCount(Long count) {
        this.count = count;
    }

    public Long getHighest() {
        return highest;
    }

    public void setHighest(Long highest) {
        this.highest = highest;
    }


}

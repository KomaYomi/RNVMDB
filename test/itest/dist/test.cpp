#include <iostream>
#include <thread>
#include <algorithm>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <random>
#include <map>
#include <vector>
#include <fstream>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <cstdint>
#include <bits/stl_algo.h>

int main() {
    std::vector<int> numbers(25);
    std::iota(numbers.begin(), numbers.end(), 0); // 填充[min, max]区间内的整数
    std::vector<int> result;
    std::random_device rd; // 用于获取随机数种子
    std::mt19937 gen(rd()); // 以随机设备作为种子的随机数生成器
    for(int i=0;i<10;i++) {
        //FIXME
        // std::sample(numbers.begin(), numbers.end(),std::back_inserter(result),10,gen);
        std::shuffle(result.begin(), result.end(), gen);
        for(auto i:result) {
            std::cout << i << " ";
        }
        std::cout << std::endl;
        result.clear();
    }
    return 0;
}


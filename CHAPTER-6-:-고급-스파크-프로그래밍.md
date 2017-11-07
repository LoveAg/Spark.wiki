## 어큐뮬레이터
* 작업 노드에서 드라이버 프로그램으로 보내는 값의 집합 연산에 대해 간단한 문법을 제공
* 작업 수행 중에 발생하는 일에 대한 개수를 디버깅 목적으로 사용. **쓰기전용**

```
val file = sc.textFile("file.txt")
val blankLines = sc.accumulator(0)
// blankLines: org.apache.spark.Accumulator[Int] = 0

val callSigns = file.flatMap(line => {
    if(line == ""){
        blankLines += 1
    }
    line.split(" ")
})

callSigns.saveAsTextFile("output.txt")
println("Blank lines : " + blankLines.value)
```

  * 드라이버에서 SparkContext.accumulator(initialValue) 메소드를 호출하여 초기 값을 가진 어큐뮬레이터를 만든다. 반환 타입은 org.apache.spark.Accumulator[T] 객체이며 T는 초기값의 타입니다.    
  * 스파크 클로저의 작업 노트 코드에서 어큐뮬레이터에 += 메소를 써서 값을 더한다.    
  * 드라이버 프로그램에서 value 속성을 불러 어큐뮬레이터의 값에 접근한다.(Lazy Evaluation을 고려하여 액션 후 확인)    

### 어큐뮬레이터와 장애 내구성
각 태스크의 업데이트는 스파크에 의해 각 어큐뮬레이터에 한 번씩만 반영된다. 액션이 아닌 RDD 트랜스포메이션에 사용되는 어큐뮬레이터에 대해서는 이런 보장을 할 수가 없다. 

### 사용자 지정 어큐뮬레이터
Double, Long, Float 등의 타입 및 AccumulatorParam을 확장한 사용자 정의 타입도 지정 가능하다.  

## 브로드캐스트 변수
스파크 연산에 쓸 크고 읽기 전용인 값을 모든 작업 노드에 효과적으로 전송하는데 쓰인다.
  * T 타입의 객체에 SparkContext.boadcast를 호출하여 Broadcase[T] 를 만든다. Serializable이라면 어떤 객체든 가능하다. 
  * value 속성으로 값에 접근한다. 
  * 변수는 각 노드에 한 번만 보내지며 읽기 전용으로 취급된다.(변경하더라도 다른 노드에 전파되지 않는다.)

### 브로드캐스트 최적화
바이트 사이즈가 큰 값들을 브로드캐스팅할 때 값을 직렬화하거나 직렬화된 값을 네트워크로 보내는 시간이 오래 걸린다면 해당 부분이 쉽게 병목이 될 수 있으므로 빠르고 작은 크기의 데이터 직렬화 포맷을 선택하는 것이 중요하다.

## 파티션별로 작업하기

## 외부 프로그램과 파이프로 연결하기
  * 스칼라, 자바, 파이썬이 아닌 다른 옵션으로도 원하는 작업을 수행하기 위해서 스파크는 R 스크립트 같은 다른 언어에서 스파크로 데이터를 연결해주는 파이프 메커니즘을 제공한다.    
  * pipe() 메소드를 통해 유닉스 표준 입출력 스트림을 읽고 쓸 수 있는 모든 언어로 작업의 일부를 작성할 수 있다.   

## 수치 RDD 연산들

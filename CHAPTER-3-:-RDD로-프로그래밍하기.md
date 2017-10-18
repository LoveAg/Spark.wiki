### RDD(Reslient Distributed Dataset) 
*  분산되어 존재하는 데이터 요소들의 모임     
* 스파크에서의 모든 작업은 새로운 RDD를 만들거나 존재하는 RDD를 변형하거나 결과 계산을 위해 RDD에서 연산을 호출하는 것 중의 하나로 표현    
* 내부적으로는 자동으로 RDD에 있는 데이터들을 클러스터에 분배하며 클러스터 위에서 수행하는 연산들을 병렬화한다.    


### RDD 기초
* 분산되어 있는 변경 불가능한 객체 모음
* 트랜스포메이션(transformation) : 존재하는 RDD에서 새로운 RDD를 만들어 낸다. (ex. filter)
* 액션(action) : RDD를 기초로 결과 값을 계산하며 그 값을 드라이버 프로그램에 되돌려 주거나 외부 스토리지에 저장한다. (ex. first)
* 여유로운 방식(lazy evaluation) : 아무때나 새로운 RDD를 정의할 수는 있지만 처음 액션을 사용하는 시점에서 처리한다. 한번에 모든 트랜스포메이션끼리의 연계를 파악하여 결과 도출에 필요한 데이터만 연산한다.
* RDD.persist : 여러액션에서 RDD 하나를 재사용하고 싶을때 사용하여 계속 결과를 유지하도록 요청한다. (cache는 기본 스토리지 설정에서는 persist를 호출하는 것과 동일)


### RDD 생성하기
* RDD를 만드는 두가지 방법, 외부 데이터세트의 로드와 직접 만든 드라이버 프로그램에서 데이터 집합을 병렬화 하는 것을 제공한다.
> scala> val lines = sc.parallelize(List("pandas", "I like pandas"))     
> lines: org.apache.spark.rdd.RDD[String] = ParallelCollectionRDD[22] at parallelize at <console>:48     
> scala> lines.count      
> res3: Long = 2  
> scala> lines.first     
> res5: String = pandas

### RDD 연산
* 트랜스포메이션과 액션을 지원하며 RDD 반환할 경우 트랜스포메이션이고 그 외 다른 데이터 타입을 반환하다.     
 * * 트랜스포메이션 : 새로운 RDD를 만들어 돌려주는 연산 방식    
> inputRDD --- filter ---> errorsRDD ------ union ---> badLinesRDD (총 4개의 RDD가 생성됨)      
>          --- filter ---> warningsRDD ---- union --->  
> filter, union은 입력할 수 있는 RDD 개수가 다르지만 새로운 RDD를 생성한다. RDD 개수는 제한없이 입력할 수 있다.          
 * * 액션 : 

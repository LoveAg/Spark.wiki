## 배경
스파크는 하둡 맵리듀스에서 지원하는 InputFormat과 OutputFormat 인터페이스를 통해 데이터에 접근할 수 있는데, 이는 흔히 쓰이는 많은 파일 포맷과 저장 시스템을 사용할 수 있다는 뜻이다.


**파일 포맷과 파일 시스템  **   
NFS, HDFS, 아마존 S3 같은 로컬/분산 파일 시스템에 저장된 데이터를 위해 스파크는 텍스트, JSON, 시퀀스 파일, 프로토콜 버퍼 같은 다양한 파일 포맷을 지원한다.


**스파크 SQL을 사용한 구조화된 데이터   **  
스파크 SQL 모듈은 JSON이나 아파치 하이브 같은 구조화된 데이터 소스를 위해 더 훌륭하고 효과적인 API를 지원한다.    


**데이터베이스와 키/값 저장소  **   
카산드라, HBase, ElasticSearch, JDBC 지원 데이터 베이스 등에 연결하기 위한 내장 라이브러리 및 서드파티 라이브러리 지원..  


## 파일 포맷
파일 포맷의 범위는 따로 구조가 없는 텍스트 파일부터, 일부 구조화된 JSON과 구조화 포맷인 시퀀스 파일 같은 것까지를 의미한다.    

### 텍스트 파일
- RDD에 텍스트 파일 하나를 읽어 들이면 각 라인이 RDD의 개별 데이터로 들어가게 된다.   
- 동시에 여러 개의 텍스트 파일을 페어 RDD로 읽어 들일 수도 있으며, 이때 키는 파일 이름으로 하고, 데이터는 각 파일의 내용으로 하면 된다.   

* 텍스트 파일 불러오기    
  * SparkContext에 파일 Path를 주어 textFile을 호출      
    ```
    val input = sc.textFile("...filePath...")
    ```

  * 여러 개의 파일을 포함한 디렉터리 형태로 들어오는 다중 입력은 두 가지 방법으로 처리 할 수 있다.     
     * textFile 함수에 디렉터리 경로를 바로 전달.     
     * 파일들 사이즈가 작다면 SparkContext.wholeTextFiles() 메소드를 써서 입력 파일명을 키로 하는 페어 RDD를 돌려 받을 수 있다. 
     (입력 파일명에 와일드카드 사용도 지원. 예: part-*.txt)       


* 텍스트 파일 저장하기
RDD의 내용을 파일로 쓰며 디렉터리 밑에 여러 개의 파일로 출력     
```
result.saveAsTextFile(outputFile)
```

## JSON
### JSON 불러오기
- 라인별로 하나의 JSON 레코드를 갖고 있다고 가정하고 동작하며 여러 라인으로 이루어지는 파일은 전체 파일을 불러와서 각 파일별로 파싱을 해야 한다.    
- JSON 파서를 올리는 것이 부담스럽다면 mapPrtitions()를 써서 파서를 재사용할 수 있다.

### JSON 저장하기
RDD의 구조화된 데이터를 스파크의 텍스트 파일 API를 이용해서 저장할 수 있도록 문자열 RDD로 변환    
```
result.filter(p => p.lovesPandas).map(mapper.writeValueAsString(_)).saveAsTextFile(outputFile)
```

## 쉼표 구분 데이터와 탭 구분 데이터
라인당 정해진 개수만큼의 필드를 갖고 있다고 간주되며 레코드들은 한줄에 하나씩 저장된다. 간혹 여러 줄에 걸쳐 있을 경우 따로 처리해야 한다.

### CSV 불러오기
JSON 데이터를 불러오듯이 먼저 텍스트 파일을 읽고 처리하는 방식

```
val input = sc.textFile(inputFile)
val result = input.map{ line => val reader = new CSVReader(new StringReader(line)); reader.readNext(); }

개행포함된 필드가 있을 경우
val input = sc.wholeTextFiles(inputFile)
val result = input.flatMap{ case (_, txt) => val reader = new CSVReader(new StringReader(txt)); reader.readAll().map(x => Person(x(0), x(1))) } 
```

### CSV 저장하기
레코드마다 필드 이름을 쓰지 않으므로 매핑을 만들 필요가 있으며 쉬운 방법으로는 필드를 배열의 주어진 위치에 넣는 함수를 만드는 것이다.
```
pandaLovers.map(person => List (person.name, person.favoriteAnimal).toArray).mapPartitions{ .... }.saveAsTextFile(outFile)
```

## 시퀀스 파일
* 키/값 쌍의 비중첩 파일로 구성된 하둡의 파일 포맷
* 시퀀스 파일은 동기화 표시를 갖고 있어서 스파크가 그 부분까지 파일 탐색을 했을 때 필요한 레코드 경계까지만 재동기화를 할 수 있게 해준다.    
*시퀀스 파일은 하둡이 자체적인 직렬화 프레임워크로 쓰는 Writable 인터페이스를 구현한 데이터들로 구성된다.

### 시퀀스 파일 불러오기

```
val data = sc.sequenceFile(inFile, classOf[Text], classOf[IntWritable]).map{ case (x, y) => (x.totString, y.get()) }
```

### 시퀀스 파일 저장하기
기본 타입에 대해 스칼라 타입과 하둡 writable 타입 간에 묵시적 변환이 존재하므로, 기본 타입을 쓰려면 그냥 PairRDD를 saveAsSequenceFile(path)를 호출하기만 하면 데이터를 알아서 파일에 써 준다.    

```
val data = sc.parallelize(List(("Panda", 3), ("Kay", 6), ("Snail", 2)))
data.saveAsSequenceFile(outputFile)
```

## 오브젝트 파일






